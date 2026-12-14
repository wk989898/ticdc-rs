//! LZ4 frame streams around unchanged native redo framing. Index offsets
//! always address decoded bytes; hashes and retained quotas address disk bytes.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

pub const MAX_DECODED: u64 = super::codec::MAX_RECORD as u64 + 15;
pub const MAX_ENCODED: u64 = MAX_DECODED + 65536;
const MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    #[default]
    None,
    Lz4,
}
impl Compression {
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }
    pub fn encode(self, bytes: Vec<u8>) -> Result<Vec<u8>> {
        ensure!(
            bytes.len() as u64 <= MAX_DECODED,
            "redo decoded segment exceeds limit"
        );
        if self == Self::None {
            return Ok(bytes);
        }
        let info = lz4_flex::frame::FrameInfo::new()
            .block_size(lz4_flex::frame::BlockSize::Max64KB)
            .content_size(Some(bytes.len() as u64))
            .block_checksums(true)
            .content_checksum(true);
        let mut writer = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
        writer.write_all(&bytes)?;
        let encoded = writer.finish()?;
        ensure!(
            encoded.len() as u64 <= MAX_ENCODED,
            "redo encoded segment exceeds limit"
        );
        Ok(encoded)
    }
}
pub fn is_lz4(path: &Path) -> Result<bool> {
    let compressed = native_is_lz4(path)?;
    ensure!(
        File::open(path)?.metadata()?.len() <= if compressed { MAX_ENCODED } else { MAX_DECODED },
        "redo segment exceeds limit"
    );
    Ok(compressed)
}
pub fn native_is_lz4(path: &Path) -> Result<bool> {
    let mut prefix = [0; 4];
    let mut file = File::open(path)?;
    if file.metadata()?.len() < 4 {
        return Ok(false);
    }
    file.read_exact(&mut prefix)?;
    Ok(prefix == MAGIC)
}
// FrameDecoder treats EOF while reading a block header as a clean end. Check
// the envelope first so missing end markers and trailing data cannot pass.
fn envelope(path: &Path) -> Result<()> {
    envelope_limits(path, MAX_ENCODED, MAX_DECODED)
}
fn envelope_limits(path: &Path, encoded: u64, decoded: u64) -> Result<()> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    ensure!(size <= encoded, "redo encoded segment exceeds limit");
    let mut header = [0; 6];
    file.read_exact(&mut header)?;
    ensure!(
        header[..4] == MAGIC && header[4] >> 6 == 1,
        "invalid LZ4 frame header"
    );
    let flags = header[4];
    if flags & 8 != 0 {
        let mut count = [0; 8];
        file.read_exact(&mut count)?;
        ensure!(
            u64::from_le_bytes(count) <= decoded,
            "redo decoded segment exceeds limit"
        );
    }
    if flags & 1 != 0 {
        file.seek(SeekFrom::Current(4))?;
    }
    file.seek(SeekFrom::Current(1))?; // descriptor checksum, verified by decoder
    loop {
        let mut block = [0; 4];
        file.read_exact(&mut block)?;
        let block = u32::from_le_bytes(block);
        if block == 0 {
            break;
        }
        let len = (block & 0x7fff_ffff) as u64;
        ensure!(len > 0 && len <= 8 << 20, "invalid LZ4 block length");
        let next = file
            .stream_position()?
            .checked_add(len + if flags & 16 != 0 { 4 } else { 0 })
            .ok_or_else(|| anyhow::anyhow!("invalid LZ4 block range"))?;
        ensure!(next <= size, "truncated LZ4 block");
        file.seek(SeekFrom::Start(next))?;
    }
    if flags & 4 != 0 {
        let mut checksum = [0; 4];
        file.read_exact(&mut checksum)?;
    }
    ensure!(
        file.stream_position()? == size,
        "trailing data after LZ4 frame"
    );
    Ok(())
}
/// Caller supplies a private, locked reader directory. A partial decode is
/// never used, and an invalid stream cannot allocate unbounded disk space.
pub fn decode(source: &Path, target: &Path) -> Result<()> {
    let result = (|| -> Result<()> {
        envelope(source)?;
        let input = File::open(source)?;
        let mut decoder = lz4_flex::frame::FrameDecoder::new(input).take(MAX_DECODED + 1);
        let mut output = super::archive::secure_file(target)?;
        let count = std::io::copy(&mut decoder, &mut output)?;
        ensure!(count <= MAX_DECODED, "redo decoded segment exceeds limit");
        // Continue through frame trailers/checksums; io::copy reaches EOF.
        output.flush()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(target);
    }
    result
}
/// Go's max-log-size is configurable. Bound each native record while decoding
/// a large Go segment, instead of applying the Rust writer's segment limit.
pub fn decode_native(source: &Path, target: &Path) -> Result<()> {
    let result = (|| -> Result<()> {
        envelope_limits(source, i64::MAX as u64, i64::MAX as u64)?;
        let mut input = lz4_flex::frame::FrameDecoder::new(File::open(source)?);
        let mut output = super::archive::secure_file(target)?;
        while let Some(record) = super::codec::read_frame(&mut input)? {
            super::codec::write_frame(&mut output, &record)?;
        }
        output.flush()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(target);
    }
    result
}

#[cfg(test)]
#[path = "compression/tests.rs"]
mod tests;
