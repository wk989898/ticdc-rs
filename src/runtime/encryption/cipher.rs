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
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Fixture {
        commit: String,
        original_test_input_unmodified: bool,
        observations: Observations,
    }
    #[derive(Deserialize)]
    struct Observations {
        valid: Vec<Vector>,
        invalid: Vec<Invalid>,
        iv_sizes: Vec<usize>,
        block_size: usize,
    }
    #[derive(Deserialize)]
    struct Vector {
        name: String,
        key: String,
        iv: String,
        plain: String,
        ciphertext: String,
    }
    #[derive(Deserialize)]
    struct Invalid {
        key_length: usize,
        iv_length: usize,
        encrypt_code: String,
        encrypt_error: String,
        decrypt_code: String,
        decrypt_error: String,
    }

    fn fixture() -> Observations {
        let data: Fixture = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/original-encryption-cipher-cases.json"
        )))
        .unwrap();
        assert_eq!(data.commit, "07713a9579ca948514e5e208cb8aa81a2afc6790");
        assert!(data.original_test_input_unmodified);
        data.observations
    }

    fn hex(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn original_aes256_ctr_encrypt_decrypt() {
        let key = b"0123456789abcdef0123456789abcdef";
        let iv = b"1234567890abcdef";
        let plain = b"hello world";
        let cipher = Aes256CtrCipher::new();
        let encrypted = cipher.encrypt(plain, key, iv).unwrap();
        assert_ne!(encrypted, plain);
        let decrypted = cipher.decrypt(&encrypted, key, iv).unwrap();
        assert_eq!(decrypted, plain);
    }

    #[test]
    fn nist_blocks_partial_payloads_and_full_counter_carry_match_original_go() {
        let observed = fixture();
        assert_eq!(observed.valid.len(), 43);
        assert_eq!(observed.block_size, IV_SIZE);
        assert_eq!(
            observed
                .valid
                .iter()
                .filter(|v| v.name.starts_with("nist_"))
                .count(),
            3
        );
        assert_eq!(
            observed
                .valid
                .iter()
                .filter(|v| v.name.starts_with("counter_wrap_"))
                .count(),
            3
        );
        let cipher = Aes256CtrCipher::new();
        for vector in observed.valid {
            let key = hex(&vector.key);
            let iv = hex(&vector.iv);
            let plain = hex(&vector.plain);
            let expected = hex(&vector.ciphertext);
            let before = (key.clone(), iv.clone(), plain.clone());
            assert_eq!(
                cipher.encrypt(&plain, &key, &iv).unwrap(),
                expected,
                "{}",
                vector.name
            );
            assert_eq!(
                cipher.decrypt(&expected, &key, &iv).unwrap(),
                plain,
                "{}",
                vector.name
            );
            assert_eq!((key, iv, plain), before, "input mutation: {}", vector.name);
        }
    }

    #[test]
    fn key_and_iv_validation_preserve_operation_codes_and_original_error_order() {
        let observed = fixture();
        assert_eq!(observed.invalid.len(), 63);
        let cipher = Aes256CtrCipher::new();
        for vector in observed.invalid {
            let key = vec![0; vector.key_length];
            let iv = vec![0; vector.iv_length];
            let encrypted = cipher.encrypt(b"", &key, &iv).unwrap_err();
            let decrypted = cipher.decrypt(b"", &key, &iv).unwrap_err();
            assert_eq!(encrypted.native_code(), vector.encrypt_code);
            assert_eq!(encrypted.to_string(), vector.encrypt_error);
            assert_eq!(decrypted.native_code(), vector.decrypt_code);
            assert_eq!(decrypted.to_string(), vector.decrypt_error);
        }
    }

    #[test]
    fn random_iv_lengths_and_cipher_trait_follow_the_original_library_contract() {
        let observed = fixture();
        let cipher: &dyn Cipher = &Aes256CtrCipher::new();
        assert_eq!(cipher.iv_size(), observed.block_size);
        for size in observed.iv_sizes {
            assert_eq!(generate_iv(size).unwrap().len(), size);
        }
        for key_size in [16, 24, 32] {
            let key = vec![0; key_size];
            let iv = generate_iv(cipher.iv_size()).unwrap();
            let encrypted = cipher.encrypt(b"trait dispatch", &key, &iv).unwrap();
            assert_eq!(
                cipher.decrypt(&encrypted, &key, &iv).unwrap(),
                b"trait dispatch"
            );
        }
    }
}
