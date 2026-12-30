//! Native chunk column values, before SQL quoting or JSON transport projection.
use super::{decimal, sint, temporal_text, uint, Column, Datum};
use anyhow::{ensure, Result};

#[derive(Debug, PartialEq)]
pub(crate) enum ColumnValue {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float(f32),
    Double(f64),
    Text(Vec<u8>),
    Bytes(Vec<u8>),
}

impl ColumnValue {
    pub(crate) fn extracted(self) -> Self {
        match self {
            Self::Float(value) if !value.is_finite() => {
                log::warn!("the value is invalid in column: {value}");
                Self::Float(0.0)
            }
            Self::Double(value) if !value.is_finite() => {
                log::warn!("the value is invalid in column: {value}");
                Self::Double(0.0)
            }
            value => value,
        }
    }
}

pub(super) fn packed_float(raw: &[u8]) -> Result<f64> {
    ensure!(raw.len() == 8, "invalid float length");
    let bits = u64::from_be_bytes(raw.try_into()?);
    Ok(f64::from_bits(if bits & (1 << 63) != 0 {
        bits & !(1 << 63)
    } else {
        !bits
    }))
}

impl Column {
    /// Mirrors common.ExtractColVal, including its result width and byte kind.
    pub(crate) fn extract_col_value(&self, raw: Option<&[u8]>) -> Result<ColumnValue> {
        let Some(raw) = raw else {
            return Ok(ColumnValue::Null);
        };
        let text = |text: String| Ok(ColumnValue::Text(text.into_bytes()));
        match self.tp {
            13 => Ok(ColumnValue::Signed(sint(raw)?)),
            1 | 2 | 3 | 8 | 9 if self.flag & 32 == 0 => Ok(ColumnValue::Signed(sint(raw)?)),
            1 | 2 | 3 | 8 | 9 | 16 | 247 | 248 => Ok(ColumnValue::Unsigned(uint(raw)?)),
            4 => Ok(ColumnValue::Float(packed_float(raw)? as f32).extracted()),
            5 => Ok(ColumnValue::Double(packed_float(raw)?).extracted()),
            7 | 10 | 11 | 12 | 14 => {
                // Partial ColumnInfo in native helper calls can leave Decimal=-1.
                let fsp = if matches!(self.tp, 10 | 14)
                    || self.meta["type"]["Decimal"].as_i64() == Some(-1)
                {
                    0
                } else {
                    self.fsp()?
                };
                text(temporal_text(
                    raw,
                    if self.tp == 14 { 10 } else { self.tp },
                    fsp,
                )?)
            }
            245 => text(crate::json::checksum_text(raw)?),
            246 => text(decimal(raw)?),
            225 => text(crate::vector::decode(raw, self.vector_dimension()?)?),
            _ => {
                let charset = self.meta["type"]["Charset"].as_str().unwrap_or("");
                if !charset.is_empty() && charset != "binary" {
                    Ok(ColumnValue::Text(raw.to_vec()))
                } else {
                    // Vec::new is a present empty value, preserving TiCDC EmptyBytes.
                    Ok(ColumnValue::Bytes(raw.to_vec()))
                }
            }
        }
    }

    /// Project a stored cell directly. Keep the JSON number representation
    /// of FLOAT (the shortest f32 decimal) distinct from that of DOUBLE.
    #[inline]
    pub(super) fn wire_cell(&self, raw: &[u8]) -> Result<Datum<'static>> {
        use std::borrow::Cow;
        match self.tp {
            1 | 2 | 3 | 8 | 9 if self.flag & 32 == 0 => return Ok(Datum::Signed(sint(raw)?)),
            1 | 2 | 3 | 8 | 9 | 16 | 247 | 248 => return Ok(Datum::Unsigned(uint(raw)?)),
            15 | 249..=254 => return Datum::scalar(self, self.wire_bytes(raw)?),
            246 => return Ok(Datum::Text(Cow::Owned(decimal(raw)?))),
            13 if self.flag & 32 != 0 => return Ok(Datum::Unsigned(u64::try_from(sint(raw)?)?)),
            _ => {}
        }
        Ok(match self.extract_col_value(Some(raw))? {
            ColumnValue::Null => Datum::Null,
            ColumnValue::Signed(v) => Datum::Signed(v),
            ColumnValue::Unsigned(v) => Datum::Unsigned(v),
            ColumnValue::Float(v) => Datum::Float(serde_json::from_str(&v.to_string())?),
            ColumnValue::Double(v) => Datum::scalar(self, serde_json::Value::from(v))?,
            ColumnValue::Text(v) if matches!(self.tp, 7 | 10 | 11 | 12 | 225) => {
                Datum::Text(Cow::Owned(String::from_utf8(v)?))
            }
            other => Datum::scalar(self, self.wire_literal(&self.value_literal(other)?)?)?,
        })
    }

    pub(super) fn value_optional(&self, raw: Option<&[u8]>) -> Result<String> {
        // Keep binary JSON's typed SQL representation rather than reparse its text.
        if self.tp == 245 {
            if let Some(raw) = raw {
                return crate::json::binary_sql(raw);
            }
        }
        // Both text and binary string cells become the same hex literal.
        // Render from the row slice instead of copying into ColumnValue.
        if matches!(self.tp, 15 | 249..=254) {
            if let Some(bytes) = raw {
                return Ok(super::hex_literal(bytes));
            }
        }
        self.value_literal(self.extract_col_value(raw)?)
    }

    pub(super) fn value_literal(&self, value: ColumnValue) -> Result<String> {
        Ok(match value {
            ColumnValue::Null => "NULL".into(),
            ColumnValue::Signed(value) => value.to_string(),
            ColumnValue::Unsigned(value) => value.to_string(),
            ColumnValue::Float(value) => format!("{:e}", f64::from(value)),
            ColumnValue::Double(value) => format!("{value:e}"),
            ColumnValue::Text(bytes) if matches!(self.tp, 7 | 10 | 11 | 12 | 14 | 225) => {
                format!("'{}'", String::from_utf8(bytes)?)
            }
            ColumnValue::Text(bytes) if self.tp == 246 => String::from_utf8(bytes)?,
            ColumnValue::Text(bytes) | ColumnValue::Bytes(bytes) => super::hex_literal(&bytes),
        })
    }
}

#[cfg(test)]
mod original_tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    fn descriptor(value: &ColumnValue) -> Value {
        match value {
            ColumnValue::Null => json!({"type":"<nil>","value":null,"text":"<nil>"}),
            ColumnValue::Signed(n) => json!({"type":"int64","value":n,"text":n.to_string()}),
            ColumnValue::Unsigned(n) => json!({"type":"uint64","value":n,"text":n.to_string()}),
            ColumnValue::Float(n) => {
                json!({"type":"float32","value":n,"text":n.to_string(),"float_bits":n.to_bits()})
            }
            ColumnValue::Double(n) => {
                json!({"type":"float64","value":n,"text":n.to_string(),"float_bits":n.to_bits()})
            }
            ColumnValue::Text(bytes) => {
                let text = String::from_utf8(bytes.clone()).unwrap();
                json!({"type":"string","value":text,"text":text})
            }
            ColumnValue::Bytes(bytes) => {
                let text = format!(
                    "[{}]",
                    bytes
                        .iter()
                        .map(u8::to_string)
                        .collect::<Vec<_>>()
                        .join(" ")
                );
                json!({"type":"[]uint8","value":STANDARD.encode(bytes),"text":text,"nil_slice":false})
            }
        }
    }
    fn equivalent(actual: &Value, expected: &Value) -> bool {
        if actual["type"] != expected["type"] {
            return false;
        }
        if matches!(actual["type"].as_str(), Some("float32" | "float64")) {
            actual["float_bits"] == expected["float_bits"]
                && actual["value"].as_f64() == expected["value"].as_f64()
        } else {
            actual == expected
        }
    }
    fn parse_original_input(row: &Value) -> bool {
        let text = row["input_datum"]["text"].as_str().unwrap();
        match row["column"]["type"]["Tp"].as_u64().unwrap() {
            10 => chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok(),
            7 | 12 => chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").is_ok(),
            245 => serde_json::from_str::<Value>(text).is_ok(),
            tp => panic!("unexpected original input parser {tp}"),
        }
    }
    fn replay(root: &str) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-common-extract.json"
        ))
        .unwrap();
        let rows: Vec<&Value> = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root)
            .collect();
        assert!(!rows.is_empty());
        let mut latest = None;
        let mut assertions = 0;
        let mut calls = 0;
        for (position, row) in rows.iter().enumerate() {
            if row["kind"] == "extract" {
                let metadata = row["column"].clone();
                let column = Column {
                    id: metadata["id"].as_u64().unwrap(),
                    name: "original".into(),
                    tp: metadata["type"]["Tp"].as_u64().unwrap(),
                    flag: metadata["type"]["Flag"].as_u64().unwrap(),
                    generation: super::super::Generation::from_meta(&metadata),
                    meta: metadata,
                };
                let encoded = STANDARD
                    .decode(row["encoded_row"].as_str().unwrap())
                    .unwrap();
                let native = super::super::user_row(&encoded).unwrap();
                let stored = native.get(&column.id).unwrap();
                let raw = stored.as_deref();
                // chunk.Row retains NaN bits that rowcodec.EncodeFloat cannot round-trip.
                // Exercise the same normalization called by the production decoder.
                let value = match row["input_datum"]["type"].as_str() {
                    Some("float32") => ColumnValue::Float(f32::from_bits(
                        row["input_datum"]["float_bits"].as_u64().unwrap() as u32,
                    ))
                    .extracted(),
                    Some("float64") => ColumnValue::Double(f64::from_bits(
                        row["input_datum"]["float_bits"].as_u64().unwrap(),
                    ))
                    .extracted(),
                    _ => column.extract_col_value(raw).unwrap(),
                };
                let actual = descriptor(&value);
                assert!(
                    equivalent(&actual, &row["result"]),
                    "{root} {}: {actual} != {}",
                    row["site"],
                    row["result"]
                );
                let literal = match value {
                    ColumnValue::Float(n) => column.value_literal(ColumnValue::Float(n)).unwrap(),
                    ColumnValue::Double(n) => column.value_literal(ColumnValue::Double(n)).unwrap(),
                    _ => column.value_optional(raw).unwrap(),
                };
                if matches!(value, ColumnValue::Null) {
                    assert_eq!(literal, "NULL")
                }
                if matches!(value, ColumnValue::Float(_) | ColumnValue::Double(_)) {
                    assert!(literal.parse::<f64>().unwrap().is_finite());
                    assert_eq!(
                        column.wire_literal(&literal).unwrap().as_f64(),
                        actual["value"].as_f64()
                    );
                }
                calls += 1;
                println!(
                    "COMMON_EXTRACT_OPERATION_WITNESS {}",
                    json!({
                "root":root,"sequence":row["sequence"],"site":row["site"],"actual":actual,"literal":literal,
                "matched_original":true})
                );
                latest = Some(value);
            } else {
                assert_eq!(row["kind"], "assertion");
                let helper = row["helper"].as_str().unwrap();
                let value = latest.as_ref();
                let passed = match helper {
                    "NoError" => {
                        let next = rows[position + 1..]
                            .iter()
                            .find(|r| r["kind"] == "extract")
                            .unwrap();
                        parse_original_input(next)
                    }
                    "Nil" => matches!(value, Some(ColumnValue::Null)),
                    "Equal" => equivalent(&descriptor(value.unwrap()), &row["arguments"][0]),
                    "True" | "NotNil" => matches!(value, Some(ColumnValue::Bytes(_))),
                    "Len" => match value {
                        Some(ColumnValue::Bytes(bytes)) => {
                            bytes.len() as u64 == row["arguments"][1]["value"].as_u64().unwrap()
                        }
                        _ => false,
                    },
                    other => panic!("unmapped original require {other}"),
                };
                assert!(
                    passed,
                    "{root} {} ({helper}), actual={latest:?}",
                    row["site"]
                );
                assertions += 1;
                println!(
                    "COMMON_EXTRACT_ASSERTION_WITNESS {}",
                    json!({
                "root":root,"sequence":row["sequence"],"site":row["site"],"helper":helper,"passed":passed,
                "ordinal":assertions,"actual":latest.as_ref().map(descriptor)})
                );
            }
        }
        assert_eq!(
            assertions,
            rows.iter().filter(|r| r["kind"] == "assertion").count()
        );
        assert_eq!(
            calls,
            rows.iter().filter(|r| r["kind"] == "extract").count()
        );
    }
    macro_rules! original_root {
        ($name:ident,$root:literal) => {
            #[test]
            fn $name() {
                replay($root)
            }
        };
    }
    original_root!(test_extract_col_val_null, "TestExtractColValNull");
    original_root!(
        test_extract_col_val_time_types,
        "TestExtractColValTimeTypes"
    );
    original_root!(test_extract_col_val_duration, "TestExtractColValDuration");
    original_root!(test_extract_col_val_json, "TestExtractColValJSON");
    original_root!(test_extract_col_val_decimal, "TestExtractColValDecimal");
    original_root!(
        test_extract_col_val_enum_and_set,
        "TestExtractColValEnumAndSet"
    );
    original_root!(test_extract_col_val_bit, "TestExtractColValBit");
    original_root!(
        test_extract_col_val_bytes_and_charset,
        "TestExtractColValBytesAndCharset"
    );
    original_root!(
        test_extract_col_val_float_invalid,
        "TestExtractColValFloatInvalid"
    );
    original_root!(
        test_extract_col_val_vector_float32,
        "TestExtractColValVectorFloat32"
    );
    original_root!(
        test_extract_col_val_default_datum_value,
        "TestExtractColValDefaultDatumValue"
    );
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_projection_matches_sql_conversion_for_temporal_vector_and_floats() -> Result<()> {
        let column = |tp| Column {
            id: 1,
            name: "value".into(),
            tp,
            flag: 0,
            generation: super::super::Generation::Regular,
            meta: json!({"type":{"Decimal":6, "Flen":3}}),
        };
        let check = |tp, data: &[u8]| -> Result<()> {
            let c = column(tp);
            let legacy = c.wire_literal(&c.value(data)?)?;
            assert_eq!(
                serde_json::to_vec(&c.wire_cell(data)?)?,
                serde_json::to_vec(&legacy)?,
                "type {tp}"
            );
            Ok(())
        };
        for x in [
            0.0_f64,
            -0.0,
            0.1,
            -17.25,
            1e-20,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ] {
            let bits = x.to_bits();
            let packed = if bits >> 63 == 1 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            for tp in [4, 5] {
                check(tp, &packed.to_be_bytes())?;
            }
        }
        let date = ((2024u64 * 13 + 2) << 46) | (29 << 41);
        check(10, &date.to_le_bytes())?;
        for tp in [7, 12] {
            check(tp, &(date | (13 << 36) | 654321).to_le_bytes())?;
        }
        check(11, &(-123456789000i64).to_le_bytes())?;
        check(225, &crate::vector::encode("[1.0,-0.25,3]")?)?;
        assert!(column(225).wire_cell(&[0; 3]).is_err());
        assert!(column(5).wire_cell(&[0; 4]).is_err());
        Ok(())
    }
}
