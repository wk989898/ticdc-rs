//! Binary writer for the pinned Simple protocol schema in message.avsc.
//! Avro maps are ordered here for reproducibility; map order has no wire meaning.
use super::*;

pub(super) enum Datum {
    Null,
    Long(i64),
    Float(f32),
    Double(f64),
    String(Vec<u8>),
    Bytes(Vec<u8>),
    Timestamp(Value),
    Unsigned(i64),
}
pub(super) struct Writer(pub Vec<u8>);
impl Writer {
    pub fn long(&mut self, n: i64) {
        let mut n = ((n as u64) << 1) ^ ((n >> 63) as u64);
        while n >= 128 {
            self.0.push(n as u8 | 128);
            n >>= 7;
        }
        self.0.push(n as u8);
    }
    pub fn boolean(&mut self, value: bool) {
        self.0.push(u8::from(value));
    }
    pub fn bytes(&mut self, value: &[u8]) {
        self.long(value.len() as i64);
        self.0.extend_from_slice(value);
    }
    pub fn string(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }
    pub fn option<T>(&mut self, value: Option<T>, emit: impl FnOnce(&mut Self, T)) {
        self.long(i64::from(value.is_some()));
        if let Some(value) = value {
            emit(self, value);
        }
    }
    pub fn array<T>(&mut self, values: &[T], mut emit: impl FnMut(&mut Self, &T)) {
        if !values.is_empty() {
            self.long(values.len() as i64);
            for value in values {
                emit(self, value);
            }
        }
        self.long(0);
    }
    fn cells<T: WireCell>(&mut self, values: Option<&Columns<'_, T>>) -> Result<()> {
        self.long(i64::from(values.is_some()));
        let Some(values) = values else { return Ok(()) };
        let Columns::Avro(values) = values else {
            anyhow::bail!("Simple Avro row has JSON columns")
        };
        if !values.is_empty() {
            self.long(values.len() as i64);
            for (name, value) in values {
                self.string(name);
                match value {
                    Datum::Null => self.long(0),
                    Datum::Long(n) => {
                        self.long(1);
                        self.long(*n);
                    }
                    Datum::Float(n) => {
                        self.long(2);
                        self.0.extend(n.to_le_bytes());
                    }
                    Datum::Double(n) => {
                        self.long(3);
                        self.0.extend(n.to_le_bytes());
                    }
                    Datum::String(bytes) => {
                        self.long(4);
                        self.bytes(bytes);
                    }
                    Datum::Bytes(bytes) => {
                        self.long(5);
                        self.bytes(bytes);
                    }
                    Datum::Timestamp(v) => {
                        self.long(6);
                        self.string(v["location"].as_str().context("Avro timestamp location")?);
                        self.string(v["value"].as_str().context("Avro timestamp value")?);
                    }
                    Datum::Unsigned(n) => {
                        self.long(7);
                        self.long(*n);
                    }
                }
            }
        }
        self.long(0);
        Ok(())
    }
}
pub(super) fn encode<T: WireCell>(env: &Envelope<'_, T>) -> Result<Vec<u8>> {
    let mut out = Writer(Vec::new());
    // The root union contains twelve named records, ending with Message.
    out.long(11);
    let branch = match env.kind.as_str() {
        "WATERMARK" => 0,
        "BOOTSTRAP" => 1,
        "INSERT" | "UPDATE" | "DELETE" => 3,
        _ => 2,
    };
    out.long(branch); // MessageType enum
    out.long(branch); // payload union
    out.long(env.version.into());
    match branch {
        0 => {
            out.long(env.commit_ts as i64);
            out.long(env.build_ts);
        }
        1 => {
            out.long(env.build_ts);
            env.table_schema
                .as_ref()
                .context("Avro bootstrap schema")?
                .write_avro(&mut out)?;
        }
        2 => {
            out.long(match env.kind.as_str() {
                "CREATE" => 0,
                "ALTER" => 1,
                "ERASE" => 2,
                "RENAME" => 3,
                "TRUNCATE" => 4,
                "CINDEX" => 5,
                "DINDEX" => 6,
                _ => 7,
            });
            out.string(&env.sql);
            out.long(env.commit_ts as i64);
            out.long(env.build_ts);
            out.long(i64::from(env.table_schema.is_some()));
            if let Some(schema) = &env.table_schema {
                schema.write_avro(&mut out)?;
            }
            out.long(i64::from(env.pre_table_schema.is_some()));
            if let Some(schema) = &env.pre_table_schema {
                schema.write_avro(&mut out)?;
            }
        }
        3 => {
            out.string(&env.schema);
            out.string(&env.table);
            out.long(env.table_id);
            out.long(match env.kind.as_str() {
                "INSERT" => 0,
                "UPDATE" => 1,
                _ => 2,
            });
            out.long(env.commit_ts as i64);
            out.long(env.build_ts);
            out.long(env.schema_version as i64);
            out.option(
                (!env.claim_check_location.is_empty()).then_some(&env.claim_check_location),
                |w, s| w.string(s),
            );
            out.option(env.handle_key_only.then_some(true), |w, v| w.boolean(v));
            out.option(env.checksum.as_ref(), |w, c| {
                w.long(c.version.into());
                w.boolean(c.corrupted);
                w.long(c.current.into());
                w.long(c.previous.into());
            });
            out.cells(env.data.as_ref())?;
            out.cells(env.old.as_ref())?;
        }
        _ => unreachable!(),
    }
    Ok(out.0)
}
fn integer(value: &Value) -> Result<i64> {
    if let Some(n) = value.as_i64() {
        return Ok(n);
    }
    if let Some(n) = value.as_u64() {
        return Ok(n as i64);
    }
    let text = value.as_str().context("Avro integer is not numeric")?;
    text.parse::<i64>()
        .or_else(|_| text.parse::<u64>().map(|n| n as i64))
        .context("Avro integer")
}
pub(super) fn columns(
    table: &Table,
    values: &[impl WireCell],
    only_keys: bool,
    selector: Option<&crate::filter::ColumnFilter>,
) -> Result<BTreeMap<String, Datum>> {
    ensure!(
        values.len() == table.columns.len(),
        "Simple Avro column count mismatch"
    );
    let mut out = BTreeMap::new();
    for (i, (col, value)) in table.columns.iter().zip(values).enumerate() {
        if col.virtual_generated()
            || selector.is_some_and(|s| !s.matches(&col.name))
            || only_keys && !table.keys.iter().any(|(k, _)| *k == i)
        {
            continue;
        }
        let json = value.json();
        let value = json.as_ref();
        let datum = if value.is_null() {
            Datum::Null
        } else {
            match col.tp {
                1..=3 | 9 | 13 | 247 | 248 => Datum::Long(integer(value)?),
                8 => {
                    if col.flag & 32 != 0 {
                        Datum::Unsigned(integer(value)?)
                    } else {
                        Datum::Long(integer(value)?)
                    }
                }
                4 => Datum::Float(value.as_f64().context("Avro FLOAT value")? as f32),
                5 => Datum::Double(value.as_f64().context("Avro DOUBLE value")?),
                7 => Datum::Timestamp(super::timestamp(
                    value.as_str().context("Avro TIMESTAMP value")?,
                )?),
                249..=252 => {
                    let bytes = STANDARD.decode(value.as_str().context("Avro BLOB wire value")?)?;
                    if col.flag & 128 != 0 {
                        Datum::Bytes(bytes)
                    } else {
                        Datum::String(bytes)
                    }
                }
                15 | 253 | 254 if col.flag & 128 != 0 => {
                    let text = value.as_str().context("Avro binary wire value")?;
                    let bytes = text
                        .split("\\x")
                        .skip(1)
                        .map(|b| u8::from_str_radix(b, 16))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    Datum::Bytes(bytes)
                }
                245 => Datum::String(
                    crate::json::checksum_from_text(
                        value.as_str().context("Avro JSON wire value")?,
                    )?
                    .into_bytes(),
                ),
                _ => Datum::String(match value {
                    Value::String(s) => s.as_bytes().to_vec(),
                    v => v.to_string().into_bytes(),
                }),
            }
        };
        out.insert(col.name.clone(), datum);
    }
    // An empty projected Avro map is a present map, including weak handle keys.
    Ok(out)
}
