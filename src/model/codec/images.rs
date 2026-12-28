//! One pair of wire projections per row, shared by dispatch and encoding.
use super::*;
use crate::cdcpb::event::Row;

/// One scalar, including borrowed text from a validated row-v2 cell.
/// Keep signed and unsigned integers distinct until the protocol boundary.
#[derive(Debug, serde::Serialize)]
#[serde(untagged)]
pub(crate) enum Datum<'a> {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float(serde_json::Number),
    Text(Cow<'a, str>),
    Bytes(RawBytes<'a>),
}

/// Row V2 binary cells stay borrowed until the protocol boundary. Generic
/// JSON consumers still see the same base64 or hexadecimal wire strings.
#[derive(Debug, PartialEq)]
pub(crate) struct RawBytes<'a> {
    pub data: &'a [u8],
    pub blob: bool,
}
impl RawBytes<'_> {
    pub(super) fn wire_text(&self) -> String {
        if self.blob {
            return STANDARD.encode(self.data);
        }
        let mut text = String::with_capacity(self.data.len() * 4);
        for &byte in self.data {
            text.push_str(r"\x");
            text.push(HEX[(byte >> 4) as usize] as char);
            text.push(HEX[(byte & 15) as usize] as char);
        }
        text
    }
}
impl serde::Serialize for RawBytes<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.wire_text())
    }
}
impl PartialEq for Datum<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Signed(a), Self::Signed(b)) => a == b,
            (Self::Unsigned(a), Self::Unsigned(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => a == b,
            (Self::Text(a), Self::Text(b)) => a == b,
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            // V1 rows and restored defaults have already been formatted.
            (Self::Bytes(a), Self::Text(b)) | (Self::Text(b), Self::Bytes(a)) => {
                a.wire_text() == b.as_ref()
            }
            _ => false,
        }
    }
}

impl Datum<'_> {
    pub(super) fn scalar(col: &Column, value: Value) -> Result<Self> {
        Ok(match value {
            Value::Null => Self::Null,
            Value::String(s) => Self::Text(Cow::Owned(s)),
            Value::Number(n) if matches!(col.tp, 4 | 5) => Self::Float(n),
            Value::Number(n) if col.flag & 32 != 0 || matches!(col.tp, 16 | 247 | 248) => {
                Self::Unsigned(n.as_u64().context("invalid unsigned wire datum")?)
            }
            Value::Number(n) => Self::Signed(n.as_i64().context("invalid signed wire datum")?),
            _ => bail!("non-scalar wire value"),
        })
    }
}

impl From<Datum<'_>> for Value {
    fn from(value: Datum<'_>) -> Self {
        match value {
            Datum::Null => Self::Null,
            Datum::Signed(i) => Self::from(i),
            Datum::Unsigned(u) => Self::from(u),
            Datum::Float(n) => Self::Number(n),
            Datum::Text(s) => Self::String(s.into_owned()),
            Datum::Bytes(raw) => Self::String(raw.wire_text()),
        }
    }
}

/// Snapshot rows are already JSON values. Live rows can serialize their
/// datums directly, converting individual cells only for protocol-specific rules.
pub(crate) trait WireCell: serde::Serialize {
    fn json(&self) -> Cow<'_, Value>;
    fn raw_bytes(&self) -> Option<&[u8]> {
        None
    }
    fn float(&self) -> Option<f64>;
    fn text(&self) -> Option<&str>;
    fn is_null(&self) -> bool;
    fn signed(&self) -> Option<i64>;
    fn unsigned(&self) -> Option<u64>;
}
impl WireCell for Value {
    fn float(&self) -> Option<f64> {
        self.as_f64()
    }
    fn json(&self) -> Cow<'_, Value> {
        Cow::Borrowed(self)
    }
    fn text(&self) -> Option<&str> {
        self.as_str()
    }
    fn is_null(&self) -> bool {
        Value::is_null(self)
    }
    fn signed(&self) -> Option<i64> {
        self.as_i64()
    }
    fn unsigned(&self) -> Option<u64> {
        self.as_u64()
    }
}
impl WireCell for Datum<'_> {
    fn raw_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(raw) => Some(raw.data),
            _ => None,
        }
    }
    fn float(&self) -> Option<f64> {
        match self {
            Self::Float(n) => n.as_f64(),
            _ => self.json().as_f64(),
        }
    }
    fn json(&self) -> Cow<'_, Value> {
        Cow::Owned(match self {
            Self::Null => Value::Null,
            Self::Signed(i) => Value::from(*i),
            Self::Unsigned(u) => Value::from(*u),
            Self::Float(n) => Value::Number(n.clone()),
            Self::Text(s) => Value::String(s.to_string()),
            Self::Bytes(raw) => Value::String(raw.wire_text()),
        })
    }
    fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
    fn signed(&self) -> Option<i64> {
        match self {
            Self::Signed(n) => Some(*n),
            Self::Unsigned(n) => i64::try_from(*n).ok(),
            _ => None,
        }
    }
    fn unsigned(&self) -> Option<u64> {
        match self {
            Self::Unsigned(n) => Some(*n),
            Self::Signed(n) => u64::try_from(*n).ok(),
            _ => None,
        }
    }
    fn text(&self) -> Option<&str> {
        if let Self::Text(s) = self {
            Some(s)
        } else {
            None
        }
    }
}

#[cfg(test)]
pub(crate) type WireBuffers = Buffers<Value>;
pub(crate) type TypedBuffers<'r> = Buffers<Datum<'r>>;

pub(crate) struct Buffers<T> {
    before: Vec<T>,
    after: Vec<T>,
}
impl<T> Default for Buffers<T> {
    fn default() -> Self {
        Self {
            before: Vec::new(),
            after: Vec::new(),
        }
    }
}

pub(crate) struct WireImages<'a, T = Value> {
    pub before: Option<&'a [T]>,
    pub after: Option<&'a [T]>,
}

impl<T> WireImages<'_, T> {
    pub fn routing_values(&self) -> Option<&[T]> {
        self.after.or(self.before)
    }
}

impl<T> Buffers<T> {
    #[cfg(test)]
    pub fn decode<'r>(&mut self, table: &Table, row: &'r Row) -> Result<WireImages<'_, T>>
    where
        T: From<Datum<'r>> + PartialEq,
    {
        self.decode_selected(table, row, None, false)
    }

    pub fn decode_selected<'r>(
        &mut self,
        table: &Table,
        row: &'r Row,
        mask: Option<&[bool]>,
        suppress_unchanged: bool,
    ) -> Result<WireImages<'_, T>>
    where
        T: From<Datum<'r>> + PartialEq,
    {
        self.before.clear();
        self.after.clear();
        ensure!(matches!(row.op_type, 1 | 2), "unknown row operation");
        let old = !row.old_value.is_empty();
        let new = row.op_type == 1;
        if old || new {
            let handle = table.wire_handle(&row.key)?;
            if let Some(mask) = mask {
                ensure!(
                    mask.len() == table.columns.len(),
                    "decode mask width mismatch"
                );
            }
            if old {
                table.wire_into(&handle, &row.old_value, &mut self.before, mask)?;
            }
            if new {
                table.wire_into(&handle, &row.value, &mut self.after, mask)?;
            }
            // Open and Canal suppress no-op updates before projection. If the
            // visible fields tie, compare the full row to preserve that rule.
            if suppress_unchanged
                && mask.is_some()
                && old
                && new
                && self.before == self.after
                && row.value != row.old_value
            {
                table.wire_into(&handle, &row.old_value, &mut self.before, None)?;
                table.wire_into(&handle, &row.value, &mut self.after, None)?;
            }
        }
        Ok(WireImages {
            before: old.then_some(self.before.as_slice()),
            after: new.then_some(self.after.as_slice()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_views_keep_routing_and_protocol_bytes() -> Result<()> {
        let (table, row) = crate::codec::bench::binary_fixture(8)?;
        let plans = crate::mq::plans::Plans::default();
        let router = crate::mq_route::Spec {
            case_sensitive: true,
            rules: vec![crate::mq_route::Rule {
                matcher: vec!["*.*".into()],
                topic: String::new(),
                partition: "columns".into(),
                index: String::new(),
                columns: vec!["u".into(), "v".into()],
            }],
        }
        .compile(false)?;
        let plan = router.cached_plan(&table, &plans)?;
        let mut buffers = TypedBuffers::default();
        let images = buffers.decode(&table, &row)?;
        let after = images.after.unwrap();
        let before = images.before.unwrap();
        let new = table.wire_values(&row.key, &row.value)?;
        let old = table.wire_values(&row.key, &row.old_value)?;
        let payload = &row.value[6 + 7 * 8..];
        assert_eq!(after[1].raw_bytes().unwrap().as_ptr(), payload.as_ptr());
        assert_eq!(after[2].raw_bytes().unwrap(), &payload[128..256]);
        assert_eq!(
            after[1],
            Datum::Text(Cow::Borrowed(new[1].as_str().unwrap()))
        );
        assert_eq!(serde_json::to_vec(after)?, serde_json::to_vec(&new)?);
        assert_eq!(
            plan.partition(after, 42)?.key,
            plan.partition(&new, 42)?.key
        );
        let mut open = crate::open::RowEncoder::new(&table, None, &plans);
        let typed = open.encode(42, None, Some(after), Some(before))?;
        let snapshot = open.encode(42, None, Some(&new), Some(&old))?;
        assert_eq!(typed.value, snapshot.value);
        let cfg = crate::debezium::Config::default();
        let dbz = crate::debezium::RowEncoder::new(&table, &cfg, None, &plans)?;
        let typed = dbz.encode(42, Some(after), Some(before), 1)?;
        let snapshot = dbz.encode(42, Some(&new), Some(&old), 1)?;
        assert_eq!(typed.key, snapshot.key);
        assert_eq!(typed.value, snapshot.value);
        let cfg = crate::canal::Config::default();
        let canal = crate::canal::RowEncoder::new(&table, &cfg, None, &plans)?;
        let normalized = |packet: crate::message::Message| -> Result<Value> {
            let mut document: Value = serde_json::from_slice(&packet.value)?;
            document["ts"] = Value::Null;
            Ok(document)
        };
        assert_eq!(
            normalized(canal.encode(42, Some(after), Some(before), usize::MAX, None)?)?,
            normalized(canal.encode(42, Some(&new), Some(&old), usize::MAX, None)?)?
        );
        let selector = crate::filter::ColumnFilter::compile(&["id".into()])?;
        let mask = plans.decode_mask(&table, Some(&selector), Some(plan));
        let projected = buffers.decode_selected(&table, &row, mask, false)?;
        let values = projected.after.unwrap();
        assert_eq!(
            plan.partition(values, 42)?.key,
            plan.partition(&new, 42)?.key
        );
        assert!(values[3..].iter().all(WireCell::is_null));
        Ok(())
    }

    #[test]
    fn identical_reordered_preimage_is_still_a_noop_after_selection() -> Result<()> {
        let (table, mut row) = crate::codec::bench::fixture(4, false)?;
        row.old_value = row.value.clone();
        // Swap the first two column IDs and their one-byte values.
        row.old_value.swap(6, 7);
        let data = row.old_value.len() - 3;
        row.old_value.swap(data, data + 1);
        assert_eq!(
            table.wire_values(&row.key, &row.value)?,
            table.wire_values(&row.key, &row.old_value)?
        );
        let selector = crate::filter::ColumnFilter::compile(&["id".into()])?;
        let plans = crate::mq::plans::Plans::default();
        let mask = plans.decode_mask(&table, Some(&selector), None);
        let mut buffers = TypedBuffers::default();
        let images = buffers.decode_selected(&table, &row, mask, true)?;
        assert_eq!(images.before, images.after);
        Ok(())
    }

    #[test]
    fn filtered_updates_preserve_noop_detection_and_validate_offsets() -> Result<()> {
        let (table, mut row) = crate::codec::bench::fixture(4, false)?;
        let selector = crate::filter::ColumnFilter::compile(&["id".into()])?;
        let plans = crate::mq::plans::Plans::default();
        let mask = plans.decode_mask(&table, Some(&selector), None);
        let mut buffers = TypedBuffers::default();
        let images = buffers.decode_selected(&table, &row, mask, true)?;
        assert_ne!(images.before, images.after);
        row.old_value = row.value.clone();
        let mut buffers = TypedBuffers::default();
        let images = buffers.decode_selected(&table, &row, mask, true)?;
        assert_eq!(images.before, images.after);
        row.value.pop();
        assert!(TypedBuffers::default()
            .decode_selected(&table, &row, mask, false)
            .is_err());
        Ok(())
    }

    #[test]
    fn borrowed_text_and_integer_images_match_snapshot_bytes_and_routing() -> Result<()> {
        let (mut table, mut row) = super::super::bench::fixture(4, false)?;
        table.columns[1].tp = 253;
        table.columns[2].flag |= 32;
        let raw = |text: &str| {
            let n = text.len() as u8;
            let mut data = vec![128, 0, 2, 0, 1, 0, 2, 3, 4, n, 0, n + 8, 0];
            data.extend_from_slice(text.as_bytes());
            data.extend_from_slice(&u64::MAX.to_le_bytes());
            data
        };
        row.value = raw("文<&>\n\\\"");
        row.old_value = raw("");
        let values = [
            Value::from(42),
            Value::from("文<&>\n\\\""),
            Value::from(u64::MAX),
            Value::Null,
        ];
        let mut old = values.clone();
        old[1] = Value::from("");
        let router = crate::mq_route::Spec {
            case_sensitive: true,
            rules: vec![crate::mq_route::Rule {
                matcher: vec!["*.*".into()],
                topic: String::new(),
                partition: "columns".into(),
                index: String::new(),
                columns: vec!["u".into(), "v".into()],
            }],
        }
        .compile(false)?;
        let plans = crate::mq::plans::Plans::default();
        let plan = router.cached_plan(&table, &plans)?;
        let mut buffers = TypedBuffers::default();
        let images = buffers.decode(&table, &row)?;
        let after = images.after.unwrap();
        let before = images.before.unwrap();
        assert!(matches!(after[1], Datum::Text(Cow::Borrowed(_))));
        assert_eq!(after[1].text().unwrap().as_ptr(), row.value[13..].as_ptr());
        assert_eq!(after[2], Datum::Unsigned(u64::MAX));
        assert_eq!(after[3], Datum::Null);
        assert_eq!(before[1].text(), Some(""));
        assert_eq!(
            plan.partition(after, 42)?.key,
            plan.partition(&values, 42)?.key
        );
        let mut open = crate::open::RowEncoder::new(&table, None, &plans);
        let expected = open.encode(42, None, Some(&values), Some(&old))?;
        let actual = open.encode(42, None, Some(after), Some(before))?;
        assert_eq!(actual.key, expected.key);
        assert_eq!(actual.value, expected.value);
        let cfg = crate::debezium::Config::default();
        let dbz = crate::debezium::RowEncoder::new(&table, &cfg, None, &plans)?;
        let expected = dbz.encode(42, Some(&values), Some(&old), 7)?;
        let actual = dbz.encode(42, Some(after), Some(before), 7)?;
        assert_eq!(actual.key, expected.key);
        assert_eq!(actual.value, expected.value);
        Ok(())
    }

    #[test]
    fn projected_index_flags_follow_names_and_visible_parts() -> Result<()> {
        let mut raw = serde_json::from_str::<Value>(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))?["tables"]["pk"]
            .take();
        raw["index_info"] = serde_json::json!([{
            "id":2,"state":5,"is_unique":true,"is_primary":false,
            "idx_cols":[{"name":{"O":"u"},"offset":1},{"name":{"O":"v"},"offset":2}]
        }]);
        let mut table = Table::from_value(&raw, "db", "t")?;
        assert_eq!(table.wire_flags()[1] & (16 | 32), 16 | 32);
        table.columns.swap(1, 2);
        table.columns.pop();
        assert_eq!(table.wire_flags()[1] & (16 | 32), 32);
        let mut restored = Table::from_value(&raw, "db", "t")?;
        restored.set_target(crate::table_route::Name::new("other", "dest"))?;
        assert_eq!(restored.wire_flags()[1] & (16 | 32), 16 | 32);
        Ok(())
    }

    #[test]
    fn reuse_does_not_leak_old_images_or_change_partition_inputs() -> Result<()> {
        let (table, mut row) = super::super::bench::fixture(8, false)?;
        let old = table.wire_values(&row.key, &row.old_value)?;
        let new = table.wire_values(&row.key, &row.value)?;
        let mut buffers = WireBuffers::default();
        let images = buffers.decode(&table, &row)?;
        assert_eq!(images.before, Some(old.as_slice()));
        assert_eq!(images.routing_values(), Some(new.as_slice()));
        row.op_type = 2;
        let delete = buffers.decode(&table, &row)?;
        assert!(delete.after.is_none());
        assert_eq!(delete.routing_values(), Some(old.as_slice()));
        row.old_value.clear();
        assert!(buffers.decode(&table, &row)?.routing_values().is_none());
        row.op_type = 1;
        let insert = buffers.decode(&table, &row)?;
        assert!(insert.before.is_none());
        assert_eq!(insert.after, Some(new.as_slice()));
        Ok(())
    }

    #[test]
    fn integer_handle_skips_text_and_restored_image_has_precedence() -> Result<()> {
        let (mut table, mut row) = super::super::bench::fixture(3, false)?;
        let end = table.prefix.len();
        row.key[end..].copy_from_slice(&(u64::MAX ^ (1 << 63)).to_be_bytes());
        assert_eq!(table.wire_values(&row.key, &row.value)?[0], Value::from(-1));
        table.columns[0].flag |= 32;
        assert_eq!(
            table.wire_values(&row.key, &row.value)?[0],
            Value::from(u64::MAX)
        );
        let restored = [128, 0, 3, 0, 0, 0, 1, 2, 3, 1, 0, 2, 0, 3, 0, 9, 1, 2];
        assert_eq!(table.wire_values(&row.key, &restored)?[0], Value::from(9));
        row.key.pop();
        assert!(table.wire_values(&row.key, &restored).is_err());
        Ok(())
    }
}
