//! Binary writer for the pinned Simple protocol schema in message.avsc.
//! Avro maps are ordered here for reproducibility; map order has no wire meaning.
use super::*;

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
    fn cells<T: WireCell>(&mut self, image: Option<&Image<'_, T>>) -> Result<()> {
        self.long(i64::from(image.is_some()));
        let Some(image) = image else { return Ok(()) };
        if !image.offsets.is_empty() {
            self.long(image.offsets.len() as i64);
            for &i in image.offsets {
                let col = &image.table.columns[i];
                self.string(&col.name);
                self.cell(col, &image.values[i])?;
            }
        }
        self.long(0);
        Ok(())
    }
    fn cell(&mut self, col: &crate::codec::Column, value: &impl WireCell) -> Result<()> {
        if value.is_null() {
            self.long(0);
            return Ok(());
        }
        if let Some(raw) = value.raw_bytes() {
            self.long(if col.flag & 128 != 0 { 5 } else { 4 });
            self.bytes(raw);
            return Ok(());
        }
        match col.tp {
            1..=3 | 8 | 9 | 13 | 247 | 248 => {
                self.long(if col.tp == 8 && col.flag & 32 != 0 {
                    7
                } else {
                    1
                });
                self.long(integer(value)?);
            }
            4 => {
                self.long(2);
                self.0
                    .extend((value.float().context("Avro FLOAT value")? as f32).to_le_bytes());
            }
            5 => {
                self.long(3);
                self.0
                    .extend(value.float().context("Avro DOUBLE value")?.to_le_bytes());
            }
            7 => {
                self.long(6);
                let ts = super::timestamp(value.text().context("Avro TIMESTAMP value")?)?;
                self.string(ts["location"].as_str().context("Avro timestamp location")?);
                self.string(ts["value"].as_str().context("Avro timestamp value")?);
            }
            249..=252 => {
                self.long(if col.flag & 128 != 0 { 5 } else { 4 });
                self.bytes(&STANDARD.decode(value.text().context("Avro BLOB wire value")?)?);
            }
            15 | 253 | 254 if col.flag & 128 != 0 => {
                self.long(5);
                let bytes = value
                    .text()
                    .context("Avro binary wire value")?
                    .split(r"\x")
                    .skip(1)
                    .map(|b| u8::from_str_radix(b, 16))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                self.bytes(&bytes);
            }
            245 => {
                self.long(4);
                self.string(&crate::json::checksum_from_text(
                    value.text().context("Avro JSON wire value")?,
                )?);
            }
            _ => {
                self.long(4);
                if let Some(text) = value.text() {
                    self.string(text);
                } else {
                    self.string(&value.json().to_string());
                }
            }
        }
        Ok(())
    }
}
pub(super) fn encode<T: WireCell>(env: &Envelope<'_, T>) -> Result<Vec<u8>> {
    let mut out = Writer(crate::message::buffer::take(512));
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
fn integer(value: &impl WireCell) -> Result<i64> {
    if let Some(n) = value.signed() {
        return Ok(n);
    }
    if let Some(n) = value.unsigned() {
        return Ok(n as i64);
    }
    let text = value.text().context("Avro integer is not numeric")?;
    text.parse::<i64>()
        .or_else(|_| text.parse::<u64>().map(|n| n as i64))
        .context("Avro integer")
}
