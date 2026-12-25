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
mod tests {
    use super::*;

    #[test]
    fn original_encode_encrypted_data_invalid_key() {
        for key in [b"ab".as_slice(), b"abcd"] {
            let error = encode_encrypted_data(b"payload", 1, key).unwrap_err();
            assert_eq!(error.code, "CDC:ErrInvalidDataKeyID");
        }
    }

    #[test]
    fn original_encode_encrypted_data_invalid_version() {
        assert!(encode_encrypted_data(b"payload", VERSION_UNENCRYPTED, b"abc").is_err());
    }

    #[test]
    fn original_encode_decode_encrypted_data() {
        let encoded = encode_encrypted_data(b"payload", 1, b"abc").unwrap();
        assert!(is_encrypted(&encoded));
        assert_eq!(encoded[0], 1);
        let (version, key, body) = decode_encrypted_data(&encoded).unwrap();
        assert_eq!(version, 1);
        assert_eq!(key.as_bytes(), b"abc");
        assert_eq!(body, b"payload");
    }

    #[test]
    fn original_encode_decode_with_different_versions() {
        for version in [1, 2, 0x10, 0xff] {
            let encoded = encode_encrypted_data(b"payload", version, b"xyz").unwrap();
            assert!(is_encrypted(&encoded));
            assert_eq!(get_version(&encoded), version);
            let (decoded, key, body) = decode_encrypted_data(&encoded).unwrap();
            assert_eq!(decoded, version);
            assert_eq!(key.as_bytes(), b"xyz");
            assert_eq!(body, b"payload");
        }
    }

    #[test]
    fn original_encode_unencrypted_data() {
        let encoded = encode_unencrypted_data(b"plain");
        assert!(!is_encrypted(&encoded));
        assert_eq!(encoded[0], VERSION_UNENCRYPTED);
        assert_eq!(decode_unencrypted_data(&encoded).unwrap(), b"plain");
    }

    #[test]
    fn original_is_encrypted_with_legacy_data() {
        assert!(!is_encrypted(b"abc"));
        assert!(!is_encrypted(&[0, 1, 2, 3, 4, 5]));
    }

    #[test]
    fn original_is_encrypted_with_version_byte() {
        assert!(is_encrypted(b"\x01abcdata"));
        for version in [1, 2, 0x10, 0xff] {
            assert!(is_encrypted(&[
                version, b'a', b'b', b'c', b'd', b'a', b't', b'a'
            ]));
        }
        assert!(!is_encrypted(b"\x01ab"));
    }

    #[test]
    fn original_is_encrypted_with_version() {
        let data = b"\x05abcdata";
        assert!(is_encrypted_with_version(data, 5));
        assert!(!is_encrypted_with_version(data, 1));
        assert!(!is_encrypted_with_version(data, 0));
    }

    #[test]
    fn original_get_version() {
        assert_eq!(get_version(b"\x05abcdata"), 5);
        assert_eq!(get_version(b"\x05ab"), 0);
    }

    #[test]
    fn original_decode_unencrypted_data_backward_compatibility() {
        assert_eq!(decode_unencrypted_data(b"legacy").unwrap(), b"legacy");
        assert_eq!(
            decode_unencrypted_data(&[0, 1, 2, 3, 4, 5]).unwrap(),
            &[0, 1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn original_decode_unencrypted_data_with_encrypted_data() {
        let encrypted = b"\x01abcdata";
        assert_eq!(decode_unencrypted_data(encrypted).unwrap(), encrypted);
    }

    #[test]
    fn original_extract_data_key_id() {
        let encoded = encode_encrypted_data(b"payload", 1, b"xyz").unwrap();
        assert_eq!(extract_data_key_id(&encoded).unwrap().as_bytes(), b"xyz");
    }

    #[test]
    fn original_extract_data_key_id_from_unencrypted_data() {
        assert!(extract_data_key_id(&encode_unencrypted_data(b"plain")).is_err());
        assert!(extract_data_key_id(b"abc").is_err());
        assert!(extract_data_key_id(&[0, 1, 2, 3, 4, 5]).is_err());
    }

    #[test]
    fn raw_data_key_ids_preserve_binary_bytes_and_the_full_24_bit_range() {
        for id in [0, 1, 255, 256, 65535, 65536, 0xff_ffff] {
            let encoded = encode_data_key_id_24be(id).unwrap();
            assert_eq!(decode_data_key_id_24be(encoded.as_bytes()).unwrap(), id);
        }
        assert_eq!(
            encode_data_key_id_24be(0x100_0000).unwrap_err().code,
            "CDC:ErrInvalidDataKeyID"
        );
        let key = [0xff, 0x80, 0];
        assert_eq!(DataKeyId::from_bytes(&key).unwrap().as_bytes(), &key);
        assert_eq!(
            DataKeyId::from_bytes(&key[..2]).unwrap_err().code,
            "CDC:ErrInvalidDataKeyID"
        );
        assert_eq!(
            decode_data_key_id_24be(&key[..2]).unwrap_err().code,
            "CDC:ErrInvalidDataKeyID"
        );
        let encoded = encode_encrypted_data(&[0xff, 0, 0x80], 0xff, &key).unwrap();
        let (version, decoded, body) = decode_encrypted_data(&encoded).unwrap();
        assert_eq!(
            (version, decoded.as_bytes(), body),
            (0xff, &key, [0xff, 0, 0x80].as_slice())
        );
    }

    #[test]
    fn zero_key_ids_zero_expected_version_and_error_order_follow_the_format_contract() {
        let plain = encode_unencrypted_data(&[]);
        assert!(is_encrypted_with_version(&plain, 0));
        assert!(!is_encrypted(&plain));
        assert_eq!(decode_unencrypted_data(&plain).unwrap(), b"");
        let zero_key = encode_encrypted_data(&[], 1, &[0; 3]).unwrap();
        assert!(is_encrypted(&zero_key));
        assert_eq!(
            extract_data_key_id(&zero_key).unwrap_err().code,
            "CDC:ErrDecodeFailed"
        );
        for length in 0..HEADER_SIZE {
            assert_eq!(
                decode_encrypted_data(&[0xff; 4][..length])
                    .unwrap_err()
                    .code,
                "CDC:ErrDecodeFailed"
            );
        }
        assert_eq!(
            encode_encrypted_data(&[], 0, &[1; 2]).unwrap_err().code,
            "CDC:ErrInvalidDataKeyID"
        );
    }
}
