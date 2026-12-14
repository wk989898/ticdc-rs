//! The four-byte TiCDC envelope is independent of the selected cipher.
use std::fmt;

pub const HEADER_SIZE: usize = 4;
pub const VERSION_UNENCRYPTED: u8 = 0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    code: &'static str,
    detail: &'static str,
}

impl Error {
    pub fn native_code(&self) -> &'static str {
        self.code
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self.code {
            "CDC:ErrInvalidDataKeyID" => "invalid data key ID",
            "CDC:ErrEncryptionFailed" => "encryption failed",
            "CDC:ErrDecodeFailed" => "decode failed",
            _ => unreachable!(),
        };
        write!(f, "[{}]{message}: {}", self.code, self.detail)
    }
}
impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataKeyId(pub [u8; 3]);

impl DataKeyId {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.try_into().map_err(|_| Error {
            code: "CDC:ErrInvalidDataKeyID",
            detail: "data key ID must be exactly 3 bytes",
        })?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 3] {
        &self.0
    }
}

pub fn encode_data_key_id_24be(id: u32) -> Result<DataKeyId> {
    if id > 0x00ff_ffff {
        return Err(Error {
            code: "CDC:ErrInvalidDataKeyID",
            detail: "data key ID exceeds 24-bit range",
        });
    }
    Ok(DataKeyId([(id >> 16) as u8, (id >> 8) as u8, id as u8]))
}

pub fn decode_data_key_id_24be(id: &[u8]) -> Result<u32> {
    if id.len() != 3 {
        return Err(Error {
            code: "CDC:ErrInvalidDataKeyID",
            detail: "data key ID must be 3 bytes",
        });
    }
    Ok((u32::from(id[0]) << 16) | (u32::from(id[1]) << 8) | u32::from(id[2]))
}

pub fn encode_encrypted_data(data: &[u8], version: u8, key_id: &[u8]) -> Result<Vec<u8>> {
    if key_id.len() != 3 {
        return Err(Error {
            code: "CDC:ErrInvalidDataKeyID",
            detail: "data key ID must be 3 bytes",
        });
    }
    if version == VERSION_UNENCRYPTED {
        return Err(Error {
            code: "CDC:ErrEncryptionFailed",
            detail: "version cannot be 0 for encrypted data",
        });
    }
    let mut encoded = Vec::with_capacity(HEADER_SIZE + data.len());
    encoded.push(version);
    encoded.extend_from_slice(key_id);
    encoded.extend_from_slice(data);
    Ok(encoded)
}

pub fn decode_encrypted_data(data: &[u8]) -> Result<(u8, DataKeyId, &[u8])> {
    if data.len() < HEADER_SIZE {
        return Err(Error {
            code: "CDC:ErrDecodeFailed",
            detail: "data too short for encryption header",
        });
    }
    Ok((
        data[0],
        DataKeyId([data[1], data[2], data[3]]),
        &data[HEADER_SIZE..],
    ))
}

pub fn is_encrypted(data: &[u8]) -> bool {
    data.len() >= HEADER_SIZE && data[0] != VERSION_UNENCRYPTED
}

pub fn is_encrypted_with_version(data: &[u8], expected_version: u8) -> bool {
    data.len() >= HEADER_SIZE && data[0] == expected_version
}

pub fn get_version(data: &[u8]) -> u8 {
    if data.len() < HEADER_SIZE {
        0
    } else {
        data[0]
    }
}

pub fn encode_unencrypted_data(data: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(HEADER_SIZE + data.len());
    encoded.extend_from_slice(&[0; HEADER_SIZE]);
    encoded.extend_from_slice(data);
    encoded
}

pub fn decode_unencrypted_data(data: &[u8]) -> Result<&[u8]> {
    Ok(if data.starts_with(&[0; HEADER_SIZE]) {
        &data[HEADER_SIZE..]
    } else {
        data
    })
}

pub fn extract_data_key_id(data: &[u8]) -> Result<DataKeyId> {
    if data.len() < HEADER_SIZE {
        return Err(Error {
            code: "CDC:ErrDecodeFailed",
            detail: "data too short",
        });
    }
    if data[0] != VERSION_UNENCRYPTED && data[1..4] != [0; 3] {
        Ok(DataKeyId([data[1], data[2], data[3]]))
    } else {
        Err(Error {
            code: "CDC:ErrDecodeFailed",
            detail: "data is not encrypted",
        })
    }
}

#[cfg(test)]
#[path = "format/tests.rs"]
mod tests;
