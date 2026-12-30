//! Lossless private cache payloads. RPC messages remain ordinary protobufs.
use super::*;

// Wire type 7 is invalid protobuf, so this cannot prefix a legacy row.
pub(super) const PREFIX: &[u8; 4] = b"\xffSRC";
pub(super) const MIN_RAW: usize = 64 << 10;
pub(super) const MAX_RAW: usize = 64 << 20;
const HEADER: usize = 9;
const NATIVE_MAX_RAW: usize = 256 << 20;
pub(super) struct Encoded {
    pub bytes: Vec<u8>,
    pub logical_size: Option<i64>,
}
pub(super) fn encode(row: &EventRow) -> Encoded {
    let raw = row.encode_to_vec();
    if (MIN_RAW..=MAX_RAW).contains(&raw.len()) {
        let compressed = (|| -> std::io::Result<Vec<u8>> {
            let mut compressor = zstd::bulk::Compressor::new(1)?;
            compressor.include_checksum(true)?;
            compressor.compress(&raw)
        })();
        if let Ok(compressed) = compressed {
            if compressed.len().saturating_add(HEADER) < raw.len() {
                let mut bytes = Vec::with_capacity(HEADER + compressed.len());
                bytes.extend(PREFIX);
                bytes.push(1);
                bytes.extend((raw.len() as u32).to_le_bytes());
                bytes.extend(compressed);
                return Encoded {
                    bytes,
                    logical_size: Some(raw.len() as i64),
                };
            }
        }
    }
    // Compression is optional. Small, larger-than-envelope and incompressible
    // rows retain the original representation and acceptance behavior.
    Encoded {
        bytes: raw,
        logical_size: None,
    }
}
// Version 3 records the native configured policy, including compressions that
// expand a small or incompressible value. Version 2 is a shared payload reference.
pub(super) fn encode_event_store(row: &EventRow, compress: bool) -> Result<Encoded> {
    let raw = row.encode_to_vec();
    if !compress {
        return Ok(Encoded {
            bytes: raw,
            logical_size: None,
        });
    }
    ensure!(
        raw.len() <= NATIVE_MAX_RAW,
        "source event exceeds compression envelope bound"
    );
    let mut compressor = zstd::bulk::Compressor::new(1)?;
    compressor.include_checksum(true)?;
    let compressed = compressor.compress(&raw)?;
    let mut bytes = Vec::with_capacity(HEADER + compressed.len());
    bytes.extend(PREFIX);
    bytes.push(3);
    bytes.extend((raw.len() as u32).to_le_bytes());
    bytes.extend(compressed);
    Ok(Encoded {
        bytes,
        logical_size: Some(raw.len() as i64),
    })
}
pub(super) fn logical_len(raw: &[u8]) -> Result<usize> {
    if !raw.starts_with(PREFIX) {
        return Ok(raw.len());
    }
    ensure!(
        raw.len() >= HEADER && matches!(raw[4], 1 | 3),
        "invalid source cache payload version"
    );
    let size = u32::from_le_bytes(raw[5..HEADER].try_into()?) as usize;
    ensure!(
        if raw[4] == 1 {
            (MIN_RAW..=MAX_RAW).contains(&size)
        } else {
            size <= NATIVE_MAX_RAW
        },
        "source cache payload exceeds decode bound"
    );
    let payload = &raw[HEADER..];
    ensure!(
        !payload.is_empty() && (raw[4] == 3 || raw.len() < size),
        "invalid source cache compressed length"
    );
    let compressed_size = zstd::zstd_safe::find_frame_compressed_size(payload).map_err(|code| {
        anyhow::anyhow!(
            "invalid source cache frame: {}",
            zstd::zstd_safe::get_error_name(code)
        )
    })?;
    ensure!(
        compressed_size == payload.len(),
        "source cache payload has trailing frames or bytes"
    );
    Ok(size)
}
pub(super) fn decode(raw: &[u8]) -> Result<EventRow> {
    if !raw.starts_with(PREFIX) {
        return Ok(EventRow::decode(raw)?);
    }
    let size = logical_len(raw)?;
    let mut decoder = zstd::bulk::Decompressor::new()?;
    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(if raw[4] == 3 {
        28
    } else {
        26
    }))?;
    let decoded = decoder.decompress(&raw[HEADER..], size)?;
    ensure!(
        decoded.len() == size,
        "source cache decoded length mismatch"
    );
    Ok(EventRow::decode(decoded.as_slice())?)
}
