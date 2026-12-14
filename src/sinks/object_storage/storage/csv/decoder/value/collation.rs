// Tables contain exact per-rune keys exported from the pinned TiDB collators.
// See collation/README.md for their source, encoding and verification.
const GENERAL: &[u8] = include_bytes!("collation/general.bin");
const GBK_CHINESE: &[u8] = include_bytes!("collation/gbk_chinese.bin");
const GBK_BIN: &[u8] = include_bytes!("collation/gbk_bin.bin");
const UCA0400: &[u8] = include_bytes!("collation/unicode_0400.bin");
const UCA0900: &[u8] = include_bytes!("collation/unicode_0900.bin");

#[derive(Clone, Copy)]
pub(super) enum Collation {
    Binary,
    Padding,
    General,
    GbkChinese,
    GbkBin,
    Uca0400,
    Uca0900,
    Pinyin,
}

fn trim(mut raw: &[u8]) -> &[u8] {
    while raw.last() == Some(&b' ') {
        raw = &raw[..raw.len() - 1];
    }
    raw
}

fn rune(raw: &[u8]) -> Option<(u32, usize)> {
    let width = match *raw.first()? {
        0..=0x7f => 1,
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return None,
    };
    let text = std::str::from_utf8(raw.get(..width)?).ok()?;
    Some((text.chars().next()? as u32, width))
}

fn dense(table: &[u8], r: u32, fallback: u16) -> u16 {
    if r > 0xffff {
        fallback
    } else {
        u16::from_le_bytes([table[2 * r as usize], table[2 * r as usize + 1]])
    }
}

fn u32_at(data: &[u8], offset: usize) -> usize {
    u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap()) as usize
}

fn uca(table: &[u8], r: u32) -> Result<Vec<u8>, &'static str> {
    // The pinned 0900 implementation indexes its table at len rather than
    // taking its implicit-weight path. Its native export records this panic.
    if u32_at(table, 8) == 0x110000 && r == 0x2cea1 {
        return Err("native TiDB UCA0900 table index is out of bounds");
    }
    if r >= u32_at(table, 8) as u32 {
        return Ok(vec![0xff, 0xfd]);
    }
    let offset = u32_at(table, 16 + (r as usize >> 8) * 4);
    if offset == u32::MAX as usize {
        let a = ((r >> 15) + 0xfbc0) as u16;
        let b = ((r & 0x7fff) | 0x8000) as u16;
        return Ok([a.to_be_bytes(), b.to_be_bytes()].concat());
    }
    let i = (r as usize & 255) * 4;
    let start = u32_at(table, offset + i);
    let end = u32_at(table, offset + i + 4);
    Ok(table[offset + 1028 + start..offset + 1028 + end].to_vec())
}

fn gbk_chunk(raw: &[u8]) -> (Vec<u8>, usize) {
    // Native gbk_bin chunks by the first byte, including malformed UTF-8.
    let width = match raw[0] {
        0..=0x7f => 1,
        0x80..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
    .min(raw.len());
    let chunk = &raw[..width];
    let key = match rune(chunk) {
        Some((r, n)) if n == width => dense(GBK_BIN, r, 0x3f),
        _ => 0x3f,
    };
    (
        if key > 0xff {
            key.to_be_bytes().to_vec()
        } else {
            vec![key as u8]
        },
        width,
    )
}

// A lazy UCA iterator keeps native Compare's invalid-byte early return separate
// from Key's truncation at the first invalid byte.
struct Weights<'a> {
    raw: &'a [u8],
    pending: std::vec::IntoIter<u16>,
    collation: Collation,
}
impl Weights<'_> {
    fn next(&mut self) -> Result<Option<u16>, bool> {
        loop {
            if let Some(weight) = self.pending.next() {
                return Ok(Some(weight));
            }
            if self.raw.is_empty() {
                return Ok(None);
            }
            let (r, n) = rune(self.raw).ok_or(false)?;
            self.raw = &self.raw[n..];
            let table = if matches!(self.collation, Collation::Uca0400) {
                UCA0400
            } else {
                UCA0900
            };
            self.pending = uca(table, r)
                .map_err(|_| true)?
                .chunks_exact(2)
                .map(|v| u16::from_be_bytes([v[0], v[1]]))
                .collect::<Vec<_>>()
                .into_iter();
        }
    }
}

impl Collation {
    pub(super) fn new(name: &str) -> Self {
        match name {
            "binary" | "utf8mb4_0900_bin" => Self::Binary,
            "utf8_general_ci" | "utf8mb4_general_ci" => Self::General,
            "utf8_unicode_ci" | "utf8mb4_unicode_ci" => Self::Uca0400,
            "utf8mb4_0900_ai_ci" => Self::Uca0900,
            "gbk_bin" => Self::GbkBin,
            "gbk_chinese_ci" => Self::GbkChinese,
            "utf8mb4_zh_pinyin_tidb_as_cs" => Self::Pinyin,
            // GetCollator also uses padded utf8mb4_bin for unsupported names.
            _ => Self::Padding,
        }
    }
    fn preprocess(self, raw: &[u8]) -> &[u8] {
        if matches!(self, Self::Binary | Self::Uca0900) {
            raw
        } else {
            trim(raw)
        }
    }
    fn simple_weight(self, r: u32) -> u16 {
        if matches!(self, Self::General) {
            dense(GENERAL, r, 0xfffd)
        } else {
            dense(GBK_CHINESE, r, 0x3f)
        }
    }
    pub(super) fn key(self, raw: &[u8]) -> Result<Vec<u8>, &'static str> {
        if matches!(self, Self::Pinyin) {
            return Err("native TiDB pinyin collator is unimplemented");
        }
        let mut raw = self.preprocess(raw);
        if matches!(self, Self::Binary | Self::Padding) {
            return Ok(raw.to_vec());
        }
        let mut result = Vec::with_capacity(raw.len());
        while !raw.is_empty() {
            if matches!(self, Self::GbkBin) {
                let (key, n) = gbk_chunk(raw);
                result.extend(key);
                raw = &raw[n..];
                continue;
            }
            let Some((r, n)) = rune(raw) else {
                break;
            };
            raw = &raw[n..];
            match self {
                Self::Uca0400 => result.extend(uca(UCA0400, r)?),
                Self::Uca0900 => result.extend(uca(UCA0900, r)?),
                _ => {
                    let weight = self.simple_weight(r);
                    if matches!(self, Self::General) || weight > 0xff {
                        result.extend(weight.to_be_bytes());
                    } else {
                        result.push(weight as u8);
                    }
                }
            }
        }
        Ok(result)
    }
    pub(super) fn equal(self, left: &[u8], right: &[u8]) -> Result<bool, &'static str> {
        if matches!(self, Self::Pinyin) {
            return Err("native TiDB pinyin collator is unimplemented");
        }
        let (mut left, mut right) = (self.preprocess(left), self.preprocess(right));
        match self {
            Self::Binary | Self::Padding => return Ok(left == right),
            Self::GbkBin => return Ok(self.key(left)? == self.key(right)?),
            Self::Uca0400 | Self::Uca0900 => {
                let weights = |raw| Weights {
                    raw,
                    pending: Vec::new().into_iter(),
                    collation: self,
                };
                let (mut a, mut b) = (weights(left), weights(right));
                loop {
                    let a = match a.next() {
                        Ok(v) => v,
                        Err(false) => return Ok(true),
                        Err(true) => {
                            return Err("native TiDB UCA0900 table index is out of bounds")
                        }
                    };
                    let b = match b.next() {
                        Ok(v) => v,
                        Err(false) => return Ok(true),
                        Err(true) => {
                            return Err("native TiDB UCA0900 table index is out of bounds")
                        }
                    };
                    if a != b {
                        return Ok(false);
                    }
                    if a.is_none() {
                        return Ok(true);
                    }
                }
            }
            _ => {}
        }
        while !left.is_empty() && !right.is_empty() {
            let (Some((a, an)), Some((b, bn))) = (rune(left), rune(right)) else {
                return Ok(true);
            };
            if self.simple_weight(a) != self.simple_weight(b) {
                return Ok(false);
            }
            left = &left[an..];
            right = &right[bn..];
        }
        Ok(left.len() == right.len())
    }
}
