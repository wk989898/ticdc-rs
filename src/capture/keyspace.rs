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
#[path = "keyspace/tests.rs"]
mod tests;
