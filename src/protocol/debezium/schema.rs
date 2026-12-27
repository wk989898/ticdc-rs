use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::sync::OnceLock;

pub(super) fn source() -> Value {
    static VALUE: OnceLock<Value> = OnceLock::new();
    VALUE
        .get_or_init(|| serde_json::from_str(include_str!("source-schema.json")).unwrap())
        .clone()
}
pub(super) fn envelope(name: &str) -> Value {
    static TRANSACTION: OnceLock<Value> = OnceLock::new();
    let transaction = TRANSACTION
        .get_or_init(|| serde_json::from_str(include_str!("transaction-schema.json")).unwrap())
        .clone();
    json!({"type":"struct","optional":false,"name":name,"version":1,"fields":[source(),{"type":"string","optional":false,"field":"op"},{"type":"int64","optional":true,"field":"ts_ms"},transaction]})
}
pub(super) fn field(meta: &Value, cfg: &Config) -> Result<Value> {
    let ft = &meta["type"];
    let tp = ft["Tp"].as_u64().unwrap_or(0);
    let flag = ft["Flag"].as_u64().unwrap_or(0);
    let nullable = flag & 1 == 0;
    let length = ft["Flen"].as_i64().unwrap_or(-1);
    let decimal = ft["Decimal"].as_i64().unwrap_or(-1);
    let mut out = json!({});
    if cfg.extension {
        let mysql = columns::mysql_type(tp, ft["Charset"].as_str().unwrap_or(""))?;
        out["tidb_type"] = json!(
            if flag & 32 != 0 && !matches!(tp, 13 | 16 | 15 | 254 | 246) {
                format!("{mysql} unsigned")
            } else {
                mysql.into()
            }
        );
    }
    if tp == 16 && !columns::default_value(meta).is_null() {
        let bytes = columns::bit_default(meta)?;
        if bytes.as_ref().is_none_or(Vec::is_empty) {
            return Ok(out);
        }
    }
    let kind = match tp {
        _ if cfg.handling.string_number(tp, flag) => "string",
        15 | 249..=254 if flag & 128 != 0 && cfg.handling.binary == BinaryMode::Bytes => "bytes",
        16 => {
            if length == 1 {
                "boolean"
            } else {
                "bytes"
            }
        }
        1 => "int16",
        2 => {
            if flag & 32 != 0 {
                "int32"
            } else {
                "int16"
            }
        }
        3 => {
            if flag & 32 != 0 {
                "int64"
            } else {
                "int32"
            }
        }
        8 | 11 | 12 => "int64",
        9 | 10 | 13 | 14 => "int32",
        4 => {
            if decimal != -1 {
                "double"
            } else {
                "float"
            }
        }
        5 | 246 => "double",
        _ => "string",
    };
    out["type"] = json!(kind);
    out["optional"] = json!(nullable);
    out["field"] = meta["name"]["O"].clone();
    let logical = match tp {
        16 if length != 1 => Some("io.debezium.data.Bits"),
        247 => Some("io.debezium.data.Enum"),
        248 => Some("io.debezium.data.EnumSet"),
        10 | 14 => Some("io.debezium.time.Date"),
        12 => Some(if decimal <= 3 {
            "io.debezium.time.Timestamp"
        } else {
            "io.debezium.time.MicroTimestamp"
        }),
        7 => Some("io.debezium.time.ZonedTimestamp"),
        11 => Some("io.debezium.time.MicroTime"),
        245 => Some("io.debezium.data.Json"),
        13 => Some("io.debezium.time.Year"),
        225 => Some("io.debezium.data.TiDBVectorFloat32"),
        _ => None,
    };
    if let Some(name) = logical {
        out["name"] = json!(name);
        if tp != 225 {
            out["version"] = json!(1)
        }
    }
    if tp == 16 && length != 1 {
        out["parameters"] = json!({"length":length.to_string()})
    }
    if matches!(tp, 247 | 248) {
        let elems = ft["Elems"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|s| {
                if tp == 247 {
                    s.replace(',', "\\,").replace("\\'", "'").replace("''", "'")
                } else {
                    s.into()
                }
            })
            .collect::<Vec<_>>();
        out["parameters"] = json!({"allowed":elems.join(",")});
    }
    let default = columns::default_value(meta);
    if default.is_null() {
        return Ok(out);
    }
    let value = match tp {
        _ if cfg.handling.string_number(tp, flag) => {
            json!(default
                .as_str()
                .map(String::from)
                .unwrap_or_else(|| default.to_string()))
        }
        // Parsing through f64 would round valid BIGINT defaults above 2^53.
        8 if flag & 32 == 0 => {
            let Some(n) = default
                .as_i64()
                .or_else(|| default.as_str()?.parse::<i64>().ok())
            else {
                return Ok(out);
            };
            json!(n)
        }
        15 | 249..=254 if flag & 128 != 0 && cfg.avro.is_none() => {
            let Some(text) = default.as_str() else {
                return Ok(out);
            };
            json!(cfg.handling.binary_value(text.as_bytes()))
        }
        16 => {
            let Some(bytes) = columns::bit_default(meta)? else {
                return Ok(out);
            };
            let mut n = 0u64;
            for b in bytes {
                n = n.wrapping_shl(8) | u64::from(b)
            }
            if length == 1 {
                json!(n != 0)
            } else {
                ensure!(
                    (1..=64).contains(&length),
                    "invalid Debezium BIT default width"
                );
                json!(STANDARD.encode(&n.to_le_bytes()[..(length as usize).div_ceil(8)]))
            }
        }
        1 | 2 | 3 | 4 | 5 | 8 | 9 | 13 | 246 => {
            let Some(text) = default.as_str() else {
                return Ok(out);
            };
            let Ok(mut number) = text.parse::<f64>() else {
                return Ok(out);
            };
            if tp == 13 {
                if number < 70.0 {
                    number += 2000.0
                } else if number < 100.0 {
                    number += 1900.0
                }
            }
            serde_json::from_str::<Value>(&number.to_string())?
        }
        7 | 10 | 11 | 12 | 14 => {
            let Some(text) = default.as_str() else {
                return Ok(out);
            };
            if tp == 7 && text == "CURRENT_TIMESTAMP" && nullable {
                return Ok(out);
            }
            if tp == 7 && text != "CURRENT_TIMESTAMP" && columns::datetime(text).is_none() {
                // Native StrToDateTime accepts an all-zero date, then clamps
                // it to MinTimestamp. Parse errors instead write numeric zero.
                let zero_date = text
                    .strip_prefix("0000-00-00 ")
                    .and_then(|time| columns::duration(time).ok())
                    .is_some_and(|time| (0..86_400_000_000).contains(&time));
                if zero_date {
                    if nullable {
                        return Ok(out);
                    }
                    json!("1970-01-01T00:00:00Z")
                } else {
                    json!(0)
                }
            } else {
                match columns::temporal(tp, text, decimal, !nullable, true, chrono_tz::UTC) {
                    Ok(Value::Null) => return Ok(out),
                    Ok(v) => v,
                    Err(_) => return Ok(out),
                }
            }
        }
        _ => default,
    };
    out["default"] = value;
    Ok(out)
}
pub(super) fn fields(
    table: &Table,
    cfg: &Config,
    keys: bool,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    for (i, col) in table.columns.iter().enumerate() {
        if keys && !table.keys.iter().any(|(k, _)| *k == i)
            || !keys && selector.is_some_and(|s| !s.matches(&col.name))
        {
            continue;
        }
        let mut field = field(col.metadata(), cfg)?;
        if let Some(avro) = &cfg.avro {
            if col.virtual_generated() {
                continue;
            }
            match col.tp {
                8 if col.flag & 32 != 0 && avro.unsigned == "string" => {
                    field["type"] = json!("string")
                }
                246 if avro.decimal == "string" => field["type"] = json!("string"),
                246 => {
                    let ft = &col.metadata()["type"];
                    field["type"] = json!("bytes");
                    field["name"] = json!("org.apache.kafka.connect.data.Decimal");
                    field["parameters"] = json!({
                        "precision":ft["Flen"].as_i64().filter(|n| *n > 0).unwrap_or(10).to_string(),
                        "scale":ft["Decimal"].as_i64().unwrap_or(0).max(0).to_string()
                    });
                }
                249..=254 | 15 if col.flag & 128 != 0 => field["type"] = json!("bytes"),
                _ => {}
            }
        }
        out.push(field);
    }
    // Native Debezium includes non-visible virtual fields again in the schema.
    // Values still skip virtual generated columns.
    if cfg.avro.is_none() && !keys && table.columns.iter().any(|c| c.virtual_generated()) {
        for col in &table.columns {
            if col.virtual_generated() {
                out.push(field(col.metadata(), cfg)?);
            }
        }
    }
    Ok(out)
}
