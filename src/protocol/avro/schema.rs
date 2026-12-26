use super::*;
use anyhow::Context;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;

pub(super) fn sanitize(name: &str) -> String {
    let mut result = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_alphabetic() || c == '_' || i > 0 && c.is_ascii_digit() {
            result.push(c);
        } else {
            result.push('_');
            if i == 0 && c.is_ascii_digit() {
                result.push(c);
            }
        }
    }
    result
}
pub(super) fn namespace(keyspace: &str, schema: &str) -> String {
    if schema.is_empty() {
        sanitize(keyspace)
    } else {
        format!("{}.{}", sanitize(keyspace), sanitize(schema))
    }
}
pub(super) struct Field {
    pub index: usize,
    pub tp: u64,
    pub flag: u64,
    pub kind: String,
    pub nullable: bool,
    pub null_first: bool,
    pub length: usize,
    pub scale: usize,
    pub elements: Vec<String>,
}
pub(super) struct Plan {
    pub schema: Value,
    pub fields: Vec<Field>,
    pub extension: bool,
    pub include_before_value: bool,
    pub checksum: bool,
}
impl Plan {
    pub fn empty(&self) -> bool {
        self.fields.is_empty()
    }
    pub fn new(
        table: &Table,
        cfg: &Config,
        key: bool,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Self> {
        let raw: Value = serde_json::from_str(&table.fingerprint)?;
        let mut columns = table.columns.iter().enumerate().collect::<Vec<_>>();
        if cfg.checksum && !key {
            columns.sort_by_key(|(_, c)| c.id);
        }
        let mut fields = Vec::new();
        let mut schemas = Vec::new();
        for (index, col) in columns {
            if key && col.flag & 2 == 0 || selector.is_some_and(|s| !s.matches(&col.name)) {
                continue;
            }
            let meta = raw["cols"]
                .as_array()
                .context("Avro schema columns")?
                .iter()
                .find(|m| m["id"].as_u64() == Some(col.id))
                .context("Avro column metadata")?;
            let ft = &meta["type"];
            let unsigned = col.flag & 32 != 0;
            let binary = col.flag & 128 != 0;
            let tidb_type = match col.tp {
                1 | 2 | 3 | 9 => {
                    if unsigned {
                        "INT UNSIGNED"
                    } else {
                        "INT"
                    }
                }
                8 => {
                    if unsigned {
                        "BIGINT UNSIGNED"
                    } else {
                        "BIGINT"
                    }
                }
                4 => "FLOAT",
                5 => "DOUBLE",
                16 => "BIT",
                246 => "DECIMAL",
                15 | 253 | 254 | 249..=252 => {
                    if binary {
                        "BLOB"
                    } else {
                        "TEXT"
                    }
                }
                247 => "ENUM",
                248 => "SET",
                245 => "JSON",
                10 => "DATE",
                12 => "DATETIME",
                7 => "TIMESTAMP",
                11 => "TIME",
                13 => "YEAR",
                225 => "TiDBVECTORFloat32",
                tp => anyhow::bail!("unknown Avro MySQL type {tp}"),
            };
            let kind = match col.tp {
                1 | 2 | 9 | 13 => "int",
                3 => {
                    if unsigned {
                        "long"
                    } else {
                        "int"
                    }
                }
                8 => {
                    if unsigned && cfg.unsigned == "string" {
                        "string"
                    } else {
                        "long"
                    }
                }
                4 => "float",
                5 => "double",
                16 => "bytes",
                246 => {
                    if cfg.decimal == "precise" {
                        "decimal"
                    } else {
                        "string"
                    }
                }
                15 | 253 | 254 | 249..=252 => {
                    if binary {
                        "bytes"
                    } else {
                        "string"
                    }
                }
                _ => "string",
            };
            let length = ft["Flen"]
                .as_i64()
                .filter(|v| *v >= 0)
                .unwrap_or(if col.tp == 16 { 1 } else { 10 }) as usize;
            let scale = ft["Decimal"].as_i64().filter(|v| *v >= 0).unwrap_or(0) as usize;
            let elements = ft["Elems"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let mut parameters = json!({"tidb_type":tidb_type});
            if col.tp == 16 {
                parameters["length"] = json!(length.to_string());
            }
            if matches!(col.tp, 247 | 248) {
                parameters["allowed"] = json!(elements
                    .iter()
                    .map(|e| e.replace(',', "\\,").replace("\\'", "'").replace("''", "'"))
                    .collect::<Vec<_>>()
                    .join(","));
            }
            let mut scalar = json!({"type":if kind=="decimal" {"bytes"}else{kind},"connect.parameters":parameters});
            if kind == "decimal" {
                scalar["logicalType"] = json!("decimal");
                scalar["precision"] = json!(length);
                scalar["scale"] = json!(scale);
            }
            let mut default = meta["default"].clone();
            if col.tp == 16 && !meta["default_bit"].is_null() {
                default = meta["default_bit"].clone();
            } else if let Some(text) = default.as_str() {
                let text = text.to_owned();
                default = match kind {
                    "int" => json!(text.parse::<i64>()? as i32),
                    "long" => {
                        if unsigned {
                            json!(text.parse::<u64>()? as i64)
                        } else {
                            json!(text.parse::<i64>()?)
                        }
                    }
                    "float" => json!(text.parse::<f32>()? as f64),
                    "double" => json!(text.parse::<f64>()?),
                    "bytes" => json!(STANDARD.encode(text.as_bytes())),
                    _ => json!(text),
                };
            }
            let nullable = col.flag & 1 == 0;
            let null_first = default.is_null() || kind == "decimal";
            let mut field = json!({"name":sanitize(&col.name)});
            field["type"] = if nullable {
                if null_first {
                    json!(["null", scalar])
                } else {
                    json!([scalar, "null"])
                }
            } else {
                scalar
            };
            if nullable || kind != "decimal" && !default.is_null() {
                field["default"] = if kind == "decimal" {
                    Value::Null
                } else {
                    default
                };
            }
            schemas.push(field);
            fields.push(Field {
                index,
                tp: col.tp,
                flag: col.flag,
                kind: kind.into(),
                nullable,
                null_first,
                length,
                scale,
                elements,
            });
        }
        let name = sanitize(table.target_name());
        let namespace = namespace(&cfg.keyspace, table.target_db());
        let include_before_value = cfg.include_before_value && !key;
        let extension = cfg.extension && !key;
        if include_before_value {
            // Both images use the same projected columns, before extension fields.
            let before = json!({"type":"record","name":format!("{name}_before"),
                "namespace":namespace,"fields":schemas});
            schemas.push(json!({"name":"_ticdc_before","type":["null",before],"default":null}));
        }
        if extension || include_before_value {
            schemas.push(json!({"name":"_tidb_op","type":"string","default":""}));
        }
        if extension {
            for (name, tp, default) in [
                ("_tidb_commit_ts", "long", json!(0)),
                ("_tidb_commit_physical_time", "long", json!(0)),
            ] {
                schemas.push(json!({"name":name,"type":tp,"default":default}));
            }
            if cfg.checksum {
                for (name, tp, default) in [
                    ("_tidb_row_level_checksum", "string", json!("")),
                    ("_tidb_corrupted", "boolean", json!(false)),
                    ("_tidb_checksum_version", "int", json!(0)),
                ] {
                    schemas.push(json!({"name":name,"type":tp,"default":default}));
                }
            }
        }
        Ok(Self {
            schema: json!({"type":"record","name":name,"namespace":namespace,"fields":schemas}),
            fields,
            extension,
            include_before_value,
            checksum: cfg.checksum,
        })
    }
}
