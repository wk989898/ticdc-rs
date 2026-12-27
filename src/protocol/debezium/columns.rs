use super::*;
use anyhow::Context;
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{Datelike, NaiveDate, NaiveDateTime, TimeZone, Timelike};

pub(super) fn mysql_type(tp: u64, charset: &str) -> Result<&'static str> {
    Ok(match tp {
        0 => "unspecified",
        1 => "tinyint",
        2 => "smallint",
        3 => "int",
        4 => "float",
        5 => "double",
        6 => "null",
        7 => "timestamp",
        8 => "bigint",
        9 => "mediumint",
        10 | 14 => "date",
        11 => "time",
        12 => "datetime",
        13 => "year",
        15 | 253 => {
            if charset == "binary" {
                "varbinary"
            } else {
                "varchar"
            }
        }
        16 => "bit",
        225 => "vector",
        245 => "json",
        246 => "decimal",
        247 => "enum",
        248 => "set",
        249 => {
            if charset == "binary" {
                "tinyblob"
            } else {
                "tinytext"
            }
        }
        250 => {
            if charset == "binary" {
                "mediumblob"
            } else {
                "mediumtext"
            }
        }
        251 => {
            if charset == "binary" {
                "longblob"
            } else {
                "longtext"
            }
        }
        252 => {
            if charset == "binary" {
                "blob"
            } else {
                "text"
            }
        }
        254 => {
            if charset == "binary" {
                "binary"
            } else {
                "char"
            }
        }
        _ => anyhow::bail!("unsupported Debezium MySQL type {tp}"),
    })
}
pub(super) fn default_value(meta: &Value) -> Value {
    if meta["type"]["Tp"] == 16 && !meta["default_bit"].is_null() {
        meta["default_bit"].clone()
    } else {
        meta["default"].clone()
    }
}
pub(super) fn duration(text: &str) -> Result<i64> {
    let negative = text.starts_with('-');
    let text = text.trim_start_matches(['-', '+']);
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, ""));
    let parts = seconds
        .split(':')
        .map(str::parse::<i64>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(
        parts.len() == 3 && fraction.len() <= 6,
        "invalid Debezium TIME"
    );
    let micros = (parts[0] * 3600 + parts[1] * 60 + parts[2]) * 1_000_000
        + if fraction.is_empty() {
            0
        } else {
            fraction.parse::<i64>()? * 10i64.pow(6 - fraction.len() as u32)
        };
    Ok(if negative { -micros } else { micros })
}
pub(super) fn datetime(text: &str) -> Option<NaiveDateTime> {
    let value = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").ok()?;
    if value.nanosecond() >= 1_000_000_000 {
        return None;
    }
    Some(if value.year() < 70 {
        value.with_year(value.year() + 2000)?
    } else if value.year() < 100 {
        value.with_year(value.year() + 1900)?
    } else {
        value
    })
}
pub(super) fn date(text: &str) -> Option<i64> {
    let d = NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
    let d = if d.year() < 70 {
        d.with_year(d.year() + 2000)?
    } else if d.year() < 100 {
        d.with_year(d.year() + 1900)?
    } else {
        d
    };
    Some(d.and_hms_opt(0, 0, 0)?.and_utc().timestamp() / 86400)
}
pub(super) fn temporal(
    tp: u64,
    text: &str,
    decimal: i64,
    not_null: bool,
    from_default: bool,
    zone: chrono_tz::Tz,
) -> Result<Value> {
    if tp == 11 {
        return Ok(json!(duration(text)?));
    }
    if text == "CURRENT_TIMESTAMP" {
        return Ok(if tp == 12 {
            json!(0)
        } else if not_null {
            json!("1970-01-01T00:00:00Z")
        } else {
            Value::Null
        });
    }
    let invalid = || if not_null { json!(0) } else { Value::Null };
    if matches!(tp, 10 | 14) {
        return Ok(date(text).map_or_else(invalid, |n| json!(n)));
    }
    let Some(dt) = datetime(text) else {
        return Ok(if tp == 7 && !from_default {
            json!("1970-01-01T00:00:00Z")
        } else {
            invalid()
        });
    };
    if tp == 12 {
        return Ok(json!(if decimal <= 3 {
            dt.and_utc().timestamp_millis()
        } else {
            dt.and_utc().timestamp_micros()
        }));
    }
    let dt = if from_default {
        zone.from_local_datetime(&dt)
            .earliest()
            .context("invalid Debezium default timestamp")?
            .naive_utc()
    } else {
        dt
    };
    if dt.and_utc().timestamp() < 1 {
        return Ok(if from_default && !not_null {
            Value::Null
        } else {
            json!("1970-01-01T00:00:00Z")
        });
    }
    let mut text = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
    if decimal > 0 {
        let fraction = format!("{:06}", dt.nanosecond() / 1000);
        text.push('.');
        text.push_str(&fraction[..usize::try_from(decimal)?.min(6)]);
    }
    text.push('Z');
    Ok(json!(text))
}
pub(super) fn bit_default(meta: &Value) -> Result<Option<Vec<u8>>> {
    if let Some(s) = meta["default_bit"].as_str() {
        return Ok(Some(STANDARD.decode(s)?));
    }
    Ok(meta["default"].as_str().map(|s| s.as_bytes().to_vec()))
}
fn cell(col: &crate::codec::Column, value: &Value, handling: &Handling) -> Result<Value> {
    let meta = col.metadata();
    let ft = &meta["type"];
    let from_default = value.is_null();
    let default = default_value(meta);
    if value.is_null() && default.is_null() {
        return Ok(Value::Null);
    }
    let value = if from_default { &default } else { value };
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    Ok(match col.tp {
        tp if handling.string_number(tp, col.flag) => json!(text),
        1 | 2 | 3 | 8 | 9 | 13 => {
            if col.flag & 32 != 0 && col.tp != 13 {
                let n = text.parse::<u64>()?;
                let bits = match col.tp {
                    1 => 8,
                    2 => 16,
                    3 => 32,
                    9 => 24,
                    _ => 64,
                };
                let max = if bits == 64 {
                    u64::MAX
                } else {
                    (1u64 << bits) - 1
                };
                json!(if n > max || col.tp == 8 && n == max {
                    -1
                } else {
                    n as i64
                })
            } else {
                let n = text.parse::<i64>()?;
                let bits = match col.tp {
                    1 => 8,
                    2 => 16,
                    3 => 32,
                    9 => 24,
                    _ => 64,
                };
                json!(
                    if bits < 64 && (n < -(1i64 << (bits - 1)) || n > (1i64 << (bits - 1)) - 1) {
                        -1
                    } else {
                        n
                    }
                )
            }
        }
        4 => serde_json::from_str(&(text.parse::<f32>()?).to_string())?,
        5 | 246 => serde_json::from_str(&text.parse::<f64>()?.to_string())?,
        7 | 10 | 11 | 12 | 14 => temporal(
            col.tp,
            &text,
            ft["Decimal"].as_i64().unwrap_or(0),
            col.flag & 1 != 0,
            from_default,
            crate::sql_timestamp::server_zone()?,
        )?,
        16 => {
            let n = if from_default {
                let mut n = 0u64;
                for b in bit_default(meta)?.unwrap_or_default() {
                    n = n.wrapping_shl(8) | u64::from(b)
                }
                n
            } else {
                text.parse::<u64>()?
            };
            let length = ft["Flen"].as_i64().unwrap_or(1);
            ensure!((1..=64).contains(&length), "invalid Debezium BIT width");
            if length == 1 {
                json!(n != 0)
            } else {
                json!(STANDARD.encode(&n.to_le_bytes()[..(length as usize).div_ceil(8)]))
            }
        }
        247 | 248 => {
            if from_default {
                return Ok(json!(text));
            }
            let n = text.parse::<u64>()?;
            let elements = ft["Elems"]
                .as_array()
                .context("Debezium enum/set options")?;
            let value = if col.tp == 247 {
                n.checked_sub(1)
                    .and_then(|i| elements.get(i as usize))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned()
            } else if elements.len() < 64 && n >> elements.len() != 0 {
                String::new()
            } else {
                elements
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| n & (1u64 << i) != 0)
                    .filter_map(|(_, v)| v.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            };
            json!(value)
        }
        245 => json!(crate::json::checksum_from_text(&text)?),
        249..=252 | 15 | 253 | 254 => {
            let raw = if from_default {
                text.into_bytes()
            } else if matches!(col.tp, 249..=252) {
                STANDARD.decode(&text)?
            } else if col.flag & 128 != 0 {
                text.split("\\x")
                    .skip(1)
                    .map(|b| u8::from_str_radix(b, 16))
                    .collect::<std::result::Result<Vec<_>, _>>()?
            } else {
                text.into_bytes()
            };
            json!(if col.flag & 128 != 0 {
                handling.binary_value(&raw)
            } else {
                String::from_utf8_lossy(&raw).into_owned()
            })
        }
        _ => json!(text),
    })
}
pub(super) fn values(
    table: &Table,
    values: &[Value],
    keys: bool,
    selector: Option<&crate::filter::ColumnFilter>,
    cfg: &Config,
) -> Result<Value> {
    ensure!(
        values.len() == table.columns.len(),
        "Debezium column count mismatch"
    );
    let mut out = serde_json::Map::new();
    for (i, col) in table.columns.iter().enumerate() {
        if keys && !table.keys.iter().any(|(k, _)| *k == i)
            || !keys && (col.virtual_generated() || selector.is_some_and(|s| !s.matches(&col.name)))
        {
            continue;
        }
        let value = match &cfg.avro {
            Some(_) if values[i].is_null() => Value::Null,
            Some(avro)
                if col.tp == 246
                    || (col.tp == 8 && col.flag & 32 != 0 && avro.unsigned == "string") =>
            {
                json!(values[i]
                    .as_str()
                    .map(String::from)
                    .unwrap_or_else(|| values[i].to_string()))
            }
            _ => cell(col, &values[i], &cfg.handling)?,
        };
        out.insert(col.name.clone(), value);
    }
    Ok(Value::Object(out))
}
