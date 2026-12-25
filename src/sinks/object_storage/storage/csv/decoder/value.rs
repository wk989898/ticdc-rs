use super::*;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
mod collation;
mod decimal;
mod enum_set;
mod float;
mod integer;
mod temporal;

// Go StdEncoding requires padding but accepts nonzero unused trailing bits.
const CSV_BASE64: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

pub(crate) fn parse_base64(raw: &[u8]) -> Result<Vec<u8>> {
    Ok(CSV_BASE64.decode(
        raw.iter()
            .copied()
            .filter(|b| !matches!(b, b'\r' | b'\n'))
            .collect::<Vec<_>>(),
    )?)
}

fn unsigned(text: &str, base_zero: bool) -> Result<u64> {
    integer::unsigned(text.as_bytes(), base_zero).map_err(anyhow::Error::msg)
}
pub(crate) fn commit(text: &str) -> Result<u64> {
    unsigned(text, false)
}

// Canal also receives scalar text. Share the native numeric/temporal parsers;
// its binary, ENUM and SET wire representations are handled by that decoder.
pub(crate) fn parse_float(text: &str, single: bool) -> Result<u64> {
    float::bits(text, single).map_err(anyhow::Error::msg)
}
pub(crate) fn parse_decimal(text: &str) -> Result<String> {
    decimal::parse(text).map_err(anyhow::Error::msg)
}
pub(crate) fn timestamp_fsp(text: &str) -> u8 {
    temporal::source_fsp(text)
}
pub(crate) fn parse_datetime(text: &str, tp: u8, precision: i64) -> Result<[u32; 7]> {
    temporal::datetime_with_precision(text, tp, precision).map_err(anyhow::Error::msg)
}
pub(crate) fn parse_duration(text: &str, precision: i64) -> Result<i64> {
    temporal::duration_with_precision(text, precision).map_err(anyhow::Error::msg)
}

fn enum_set(column: &Value, raw: &[u8], set: bool) -> Result<u64> {
    let elems = column["type"]["Elems"]
        .as_array()
        .context("missing CSV ENUM/SET elements")?
        .iter()
        .map(|v| {
            v.as_str()
                .context("invalid CSV ENUM/SET element")
                .map(str::as_bytes)
        })
        .collect::<Result<Vec<_>>>()?;
    enum_set::parse(
        &elems,
        raw,
        column["type"]["Collate"].as_str().unwrap_or(""),
        set,
    )
    .map_err(anyhow::Error::msg)
}

pub(crate) fn scalar(column: &Value, raw: Option<&[u8]>, binary: &str) -> Result<Scalar> {
    let Some(raw) = raw else {
        return Ok(Scalar::Null);
    };
    let tp = column["type"]["Tp"]
        .as_u64()
        .context("missing CSV column type")?;
    let flags = column["type"]["Flag"].as_u64().unwrap_or(0);
    if matches!(tp, 15 | 253 | 254 | 249..=252) {
        let data = if column["type"]["Charset"] == "binary" {
            match binary {
                "base64" => parse_base64(raw)?,
                "hex" => {
                    ensure!(raw.len() % 2 == 0, "invalid CSV hexadecimal length");
                    raw.chunks_exact(2)
                        .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
                        .collect::<Result<Vec<_>>>()?
                }
                other => bail!("unsupported binary encoding method {other}"),
            }
        } else {
            raw.to_vec()
        };
        return Ok(Scalar::Bytes(data));
    }
    if matches!(tp, 247 | 248) {
        let ordinal = enum_set(column, raw, tp == 248)?;
        return Ok(if tp == 248 {
            Scalar::Set(ordinal)
        } else {
            Scalar::Enum(ordinal)
        });
    }
    let text = std::str::from_utf8(raw).context("invalid UTF-8 in CSV scalar")?;
    let value = match tp {
        1 | 2 | 3 | 8 | 9 if flags & 32 != 0 => {
            return Ok(Scalar::Unsigned(unsigned(text, false)?))
        }
        1 | 2 | 3 | 8 | 9 | 13 => return Ok(Scalar::Signed(text.parse()?)),
        4 => {
            return float::bits(text, true)
                .map(|bits| Scalar::Float32(f32::from_bits(bits as u32)))
                .map_err(anyhow::Error::msg)
        }
        5 => {
            return float::bits(text, false)
                .map(|bits| Scalar::Float64(f64::from_bits(bits)))
                .map_err(anyhow::Error::msg)
        }
        6 => return Ok(Scalar::Null),
        7 | 10 | 12 => {
            let [year, month, day, hour, minute, second, micro] =
                temporal::datetime(text, tp as u8).map_err(anyhow::Error::msg)?;
            return Ok(Scalar::DateTime(crate::open::decoder::DateTime {
                year: year as u16,
                month: month as u8,
                day: day as u8,
                hour: hour as u8,
                minute: minute as u8,
                second: second as u8,
                micro,
            }));
        }
        11 => {
            return temporal::duration(text)
                .map(Scalar::DurationMicros)
                .map_err(anyhow::Error::msg)
        }
        16 => return Ok(Scalar::Bit(unsigned(text, false)?)),
        246 => {
            return decimal::parse(text)
                .map(Scalar::Decimal)
                .map_err(anyhow::Error::msg)
        }
        _ => Value::String(text.to_owned()),
    };
    // Share the already native-verified JSON and vector
    // conversion. No Open packet or consumer-local table ID is constructed.
    crate::open::decoder::scalar(tp, 0, &value)
}

#[cfg(test)]
mod collation_boundary_tests {
    use super::*;
    use crate::storage::csv::decoder::Decoder;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    fn unhex(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks_exact(2)
            .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
            .collect()
    }

    fn stream(tp: u64, collation: &str, elems: &Value, input: &[u8]) -> Result<Scalar> {
        let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
            {"id":1,"name":{"O":"v","L":"v"},"type":{"Tp":tp,"Flag":0,"Elems":elems,"Collate":collation}}
        ]});
        let mut csv = b"\"I\",\"matrix\",\"collation_ref\",1,\"".to_vec();
        for &b in input {
            csv.push(b);
            if b == b'"' {
                csv.push(b);
            }
        }
        csv.extend_from_slice(b"\"\n");
        let mut decoder = Decoder::new(
            crate::storage::csv::Config {
                include_commit_ts: true,
                ..Default::default()
            },
            metadata.clone(),
            "collation_ref",
            BufReader::with_capacity(1, Cursor::new(csv)),
            "\n",
            4096,
        )
        .unwrap();
        assert!(decoder.has_next().unwrap());
        let message = decoder.next_message().unwrap();
        assert_eq!(message.record.columns, [Some(input.to_vec())]);
        let result = message.materialize();
        assert!(!decoder.has_next().unwrap());
        result.map(|event| {
            assert_eq!(event.table_info(), &metadata);
            assert_eq!(event.commit_ts, 1);
            assert_eq!(event.columns[0].mysql_type, tp);
            event.columns.into_iter().next().unwrap().value
        })
    }

    #[test]
    fn streaming_enum_set_materialization_matches_native_collations_and_schema_order() {
        let mut counts = [0usize; 3];
        for line in
            include_str!("../../../../../../tests/fixtures/csv-collation-native-go.jsonl").lines()
        {
            let r: Value = serde_json::from_str(line).unwrap();
            let tp = r[1].as_u64().unwrap();
            let result = stream(
                tp,
                r[2].as_str().unwrap(),
                &r[3],
                r[4].as_str().unwrap().as_bytes(),
            );
            if r[6] == "ok" {
                let value = result.unwrap_or_else(|e| panic!("{}: {e:#}", r[0]));
                let n = match value {
                    Scalar::Enum(n) if tp == 247 => n,
                    Scalar::Set(n) if tp == 248 => n,
                    v => panic!("unexpected {v:?}"),
                };
                assert_eq!(Some(n), r[5].as_u64(), "{}", r[0]);
                counts[0] += 1;
            } else {
                assert!(result.is_err(), "{}", r[0]);
                counts[if r[6] == "panic" { 2 } else { 1 }] += 1;
            }
        }
        assert_eq!(counts, [4458, 6908, 704]);
        println!("CSV_COLLATION_NATIVE 12070 cases;4458 native values;6908 errors;704 native panics returned as errors");
    }

    #[test]
    fn native_byte_keys_comparisons_and_enum_set_ordinals_include_invalid_utf8() {
        let mut counts = [0usize; 3];
        let mut streamed = 0;
        for line in
            include_str!("../../../../../../tests/fixtures/csv-collation-native-byte-go.jsonl")
                .lines()
        {
            let r: Value = serde_json::from_str(line).unwrap();
            let kind = r[1].as_str().unwrap();
            let name = r[2].as_str().unwrap();
            let input = unhex(r[3].as_str().unwrap());
            let c = collation::Collation::new(name);
            let mut elems = Vec::new();
            let result = match kind {
                "key" => c
                    .key(&input)
                    .map(|v| Value::String(v.iter().map(|b| format!("{b:02x}")).collect())),
                "compare" => c
                    .equal(
                        &unhex(r[4].as_str().unwrap()),
                        &unhex(r[5].as_str().unwrap()),
                    )
                    .map(Value::Bool),
                "enum" | "set" => {
                    elems = r[6]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| unhex(v.as_str().unwrap()))
                        .collect::<Vec<_>>();
                    enum_set::parse(
                        &elems.iter().map(Vec::as_slice).collect::<Vec<_>>(),
                        &input,
                        name,
                        kind == "set",
                    )
                    .map(Value::from)
                }
                _ => panic!("unexpected reference kind"),
            };
            if r[8] == "ok" {
                assert_eq!(result.as_ref().ok(), Some(&r[7]), "{}", r[0]);
                counts[0] += 1;
            } else {
                assert!(result.is_err(), "{} actual={result:?}", r[0]);
                counts[if r[8] == "panic" { 2 } else { 1 }] += 1;
            }
            if matches!(kind, "enum" | "set") {
                let texts = elems
                    .iter()
                    .map(|v| std::str::from_utf8(v))
                    .collect::<std::result::Result<Vec<_>, _>>();
                if let Ok(texts) = texts {
                    let parsed = stream(
                        if kind == "set" { 248 } else { 247 },
                        name,
                        &json!(texts),
                        &input,
                    );
                    match parsed {
                        Ok(Scalar::Enum(n) | Scalar::Set(n)) => {
                            assert_eq!(Some(Value::from(n)), result.ok(), "{}", r[0])
                        }
                        Err(_) => assert!(result.is_err(), "{}", r[0]),
                        v => panic!("unexpected {v:?}"),
                    }
                    streamed += 1;
                }
            }
        }
        assert_eq!(counts, [30827, 5642, 2325]);
        assert!(streamed > 5000);
        println!("CSV_COLLATION_NATIVE_BYTES 38794 cases;30827 values;5642 errors;2325 native panics;{streamed} one-byte streamed rows");
    }
}
