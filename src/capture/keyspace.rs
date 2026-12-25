//! Transactional API v2 key boundaries from client-go a2b634d170d9.
//! ID zero is valid for the codec; a NextGen admission policy may reject it.
use anyhow::{ensure, Result};
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Codec {
    keyspace: Option<u32>,
}

impl Codec {
    pub fn txn(id: u32) -> Result<Self> {
        ensure!(id <= 0xff_ffff, "keyspace ID exceeds 24 bits");
        Ok(Self { keyspace: Some(id) })
    }

    pub fn id(&self) -> Option<u32> {
        self.keyspace
    }

    pub fn api_version(&self) -> i32 {
        if self.keyspace.is_some() {
            2
        } else {
            0
        }
    }

    fn prefix(&self, id: u32) -> [u8; 4] {
        ((u32::from(b'x') << 24) | id).to_be_bytes()
    }

    pub fn encode_key<'a>(&self, key: &'a [u8]) -> Cow<'a, [u8]> {
        match self.keyspace {
            None => Cow::Borrowed(key),
            Some(id) => {
                let mut result = Vec::with_capacity(4 + key.len());
                result.extend_from_slice(&self.prefix(id));
                result.extend_from_slice(key);
                Cow::Owned(result)
            }
        }
    }

    pub fn encode_range<'a>(
        &self,
        start: &'a [u8],
        end: &'a [u8],
    ) -> (Cow<'a, [u8]>, Cow<'a, [u8]>) {
        let end = match self.keyspace {
            Some(id) if end.is_empty() => {
                let limit = u32::from_be_bytes(self.prefix(id)) + 1;
                Cow::Owned(limit.to_be_bytes().to_vec())
            }
            _ => self.encode_key(end),
        };
        (self.encode_key(start), end)
    }

    pub fn decode_key<'a>(&self, key: &'a [u8]) -> Result<&'a [u8]> {
        match self.keyspace {
            None => Ok(key),
            Some(id) => {
                let prefix = self.prefix(id);
                ensure!(
                    key.starts_with(&prefix),
                    "key does not belong to the keyspace"
                );
                Ok(&key[4..])
            }
        }
    }

    pub fn apply_context(&self, context: &mut crate::kvrpcpb::Context) {
        context.api_version = self.api_version();
        context.keyspace_id = self.keyspace.unwrap_or(0);
    }
    fn raw_comparable(key: &[u8]) -> Result<Vec<u8>> {
        if key.is_empty() {
            return Ok(Vec::new());
        }
        let mut input = key;
        let raw = crate::codec::uncomparable(&mut input)?;
        ensure!(input.is_empty(), "trailing bytes in comparable key");
        Ok(raw)
    }

    pub fn encode_comparable_range(&self, start: &[u8], end: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        if self.keyspace.is_none() {
            return Ok((start.to_vec(), end.to_vec()));
        }
        let start = Self::raw_comparable(start)?;
        let end = Self::raw_comparable(end)?;
        let (start, end) = self.encode_range(&start, &end);
        Ok((
            crate::codec::comparable(&start),
            crate::codec::comparable(&end),
        ))
    }

    pub fn decode_comparable_key(&self, key: &[u8]) -> Result<Vec<u8>> {
        if self.keyspace.is_none() {
            return Ok(key.to_vec());
        }
        let raw = Self::raw_comparable(key)?;
        Ok(crate::codec::comparable(self.decode_key(&raw)?))
    }

    pub fn decode_comparable_bounds(&self, start: &[u8], end: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        let Some(id) = self.keyspace else {
            return Ok((start.to_vec(), end.to_vec()));
        };
        let start = Self::raw_comparable(start)?;
        let end = Self::raw_comparable(end)?;
        let prefix = self.prefix(id);
        let limit = (u32::from_be_bytes(prefix) + 1).to_be_bytes();
        ensure!(
            start.as_slice() < limit.as_slice()
                && (end.is_empty() || end.as_slice() > prefix.as_slice()),
            "Region does not overlap keyspace"
        );
        let decode = |key: &[u8]| match key.strip_prefix(prefix.as_slice()) {
            Some(raw) if !raw.is_empty() => crate::codec::comparable(raw),
            _ => Vec::new(),
        };
        Ok((decode(&start), decode(&end)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bytes(value: &serde_json::Value) -> Vec<u8> {
        let value = value.as_str().unwrap();
        (0..value.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
            .collect()
    }
    #[test]
    fn actual_go_codec_keys_ranges_and_region_boundaries_match() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/keyspace-codec-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 513);
        for row in rows {
            let codec = Codec::txn(row["id"].as_u64().unwrap() as u32);
            if row["construction_error"] == true {
                assert!(codec.is_err());
                continue;
            }
            let codec = codec.unwrap();
            let key = bytes(&row["key"]);
            let end = bytes(&row["end"]);
            let (start, limit) = codec.encode_range(&key, &end);
            assert_eq!(codec.encode_key(&key).as_ref(), bytes(&row["encoded_key"]));
            assert_eq!(start.as_ref(), bytes(&row["encoded_start"]));
            assert_eq!(limit.as_ref(), bytes(&row["encoded_end"]));
            assert_eq!(
                crate::codec::comparable(&start),
                bytes(&row["region_start"])
            );
            assert_eq!(crate::codec::comparable(&limit), bytes(&row["region_end"]));
            assert_eq!(
                codec.decode_key(&start).unwrap(),
                bytes(&row["decoded_key"])
            );
        }
    }
    #[test]
    fn foreign_raw_truncated_and_neighbor_keys_are_rejected() {
        for id in [0, 1, 255, 256, 0xfffffe, 0xffffff] {
            let codec = Codec::txn(id).unwrap();
            for foreign in [
                vec![],
                vec![b'x'],
                vec![b'x', 0, 0],
                vec![b't'; 12],
                Codec::txn(id ^ 1).unwrap().encode_key(b"m").into_owned(),
            ] {
                assert!(codec.decode_key(&foreign).is_err());
            }
            let mut raw = codec.encode_key(b"m").into_owned();
            raw[0] = b'r';
            assert!(codec.decode_key(&raw).is_err());
            let (_, end) = codec.encode_range(b"", b"");
            assert!(codec.decode_key(&end).is_err());
        }
    }
    #[test]
    fn classic_bytes_and_default_context_encoding_are_preserved() {
        use prost::Message;
        let codec = Codec::default();
        let key = b"m\0t";
        assert!(matches!(codec.encode_key(key), Cow::Borrowed(_)));
        assert_eq!(codec.encode_range(key, b"").0.as_ref(), key);
        assert_eq!(codec.decode_key(key).unwrap(), key);
        let mut context = crate::kvrpcpb::Context::default();
        let before = context.encode_to_vec();
        codec.apply_context(&mut context);
        assert_eq!(before, context.encode_to_vec());
        Codec::txn(1).unwrap().apply_context(&mut context);
        assert_eq!(context.api_version, 2);
        assert_eq!(context.keyspace_id, 1);
    }

    #[test]
    fn scoped_region_bounds_clip_only_at_keyspace_edges() {
        for id in [0, 1, 255, 256, 0xfffffe, 0xffffff] {
            let codec = Codec::txn(id).unwrap();
            let start = crate::codec::comparable(b"m");
            let end = crate::codec::comparable(b"z");
            let (wire_start, wire_end) = codec.encode_comparable_range(&start, &end).unwrap();
            assert_eq!(
                codec
                    .decode_comparable_bounds(&wire_start, &wire_end)
                    .unwrap(),
                (start.clone(), end.clone())
            );
            assert_eq!(
                codec.decode_comparable_bounds(b"", b"").unwrap(),
                (vec![], vec![])
            );
            let (lower, upper) = codec.encode_comparable_range(b"", b"").unwrap();
            assert_eq!(
                codec.decode_comparable_bounds(&lower, &upper).unwrap(),
                (vec![], vec![])
            );
            assert!(codec.decode_comparable_bounds(&upper, b"").is_err());
            assert!(codec.decode_comparable_bounds(b"", &lower).is_err());
            assert_eq!(codec.decode_comparable_key(&wire_start).unwrap(), start);
            assert!(codec.decode_comparable_key(b"bad").is_err());
        }
    }
}
