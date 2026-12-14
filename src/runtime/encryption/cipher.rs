//! The pinned TiCDC AES-CTR contract, backed by the existing AWS-LC dependency.
use aws_lc_rs::{
    cipher::{
        Algorithm, DecryptingKey, DecryptionContext, EncryptingKey, EncryptionContext,
        UnboundCipherKey, AES_128, AES_192, AES_256,
    },
    iv::FixedLength,
};
use std::fmt;

pub const IV_SIZE: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    decrypt: bool,
    detail: &'static str,
}

impl Error {
    pub fn native_code(&self) -> &'static str {
        if self.decrypt {
            "CDC:ErrDecryptionFailed"
        } else {
            "CDC:ErrEncryptionFailed"
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let operation = if self.decrypt {
            "decryption"
        } else {
            "encryption"
        };
        write!(
            f,
            "[{}]{operation} failed: {}",
            self.native_code(),
            self.detail
        )
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

pub trait Cipher {
    fn iv_size(&self) -> usize;
    fn encrypt(&self, data: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>>;
    fn decrypt(&self, data: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>>;
}

/// The upstream name is retained; keys of 16, 24 and 32 bytes are all supported.
#[derive(Clone, Copy, Debug, Default)]
pub struct Aes256CtrCipher;

impl Aes256CtrCipher {
    pub const fn new() -> Self {
        Self
    }

    fn apply(data: &[u8], key: &[u8], iv: &[u8], decrypt: bool) -> Result<Vec<u8>> {
        let failure = |detail| Error { decrypt, detail };
        let algorithm: &'static Algorithm = match key.len() {
            16 => &AES_128,
            24 => &AES_192,
            32 => &AES_256,
            _ => return Err(failure("key must be 16, 24, or 32 bytes for AES-CTR")),
        };
        let iv: [u8; IV_SIZE] = iv.try_into().map_err(|_| failure("IV must be 16 bytes"))?;
        let key = UnboundCipherKey::new(algorithm, key)
            .map_err(|_| failure("AES key initialization failed"))?;
        let mut output = data.to_vec();
        if decrypt {
            DecryptingKey::ctr(key)
                .map_err(|_| failure("AES-CTR initialization failed"))?
                .decrypt(&mut output, DecryptionContext::Iv128(FixedLength::from(iv)))
                .map_err(|_| failure("AES-CTR operation failed"))?;
        } else {
            EncryptingKey::ctr(key)
                .map_err(|_| failure("AES-CTR initialization failed"))?
                .less_safe_encrypt(&mut output, EncryptionContext::Iv128(FixedLength::from(iv)))
                .map_err(|_| failure("AES-CTR operation failed"))?;
        }
        Ok(output)
    }
}

impl Cipher for Aes256CtrCipher {
    fn iv_size(&self) -> usize {
        IV_SIZE
    }
    fn encrypt(&self, data: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>> {
        Self::apply(data, key, iv, false)
    }
    fn decrypt(&self, data: &[u8], key: &[u8], iv: &[u8]) -> Result<Vec<u8>> {
        Self::apply(data, key, iv, true)
    }
}

pub fn generate_iv(size: usize) -> Result<Vec<u8>> {
    let mut iv = vec![0; size];
    aws_lc_rs::rand::fill(&mut iv).map_err(|_| Error {
        decrypt: false,
        detail: "IV generation failed",
    })?;
    Ok(iv)
}

#[cfg(test)]
#[path = "cipher/tests.rs"]
mod tests;
