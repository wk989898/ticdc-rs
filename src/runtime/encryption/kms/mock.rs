//! The explicit development-only mock retains the pinned AES-CTR wire format.
use super::*;
use crate::encryption::cipher::{generate_iv, Aes256CtrCipher, Cipher, IV_SIZE};

#[derive(Default)]
pub struct MockKmsClient;
impl MockKmsClient {
    pub fn new() -> Self {
        Self
    }
    pub fn encrypt_master_key(&self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let key = std::array::from_fn::<_, 32, _>(|i| i as u8);
        let result = (|| -> Result<Vec<u8>> {
            let mut iv = generate_iv(IV_SIZE)?;
            let encrypted = Aes256CtrCipher.encrypt(plaintext, &key, &iv)?;
            iv.extend(encrypted);
            Ok(iv)
        })();
        result.map_err(|error| Error::caused("CDC:ErrEncodeFailed", "encode failed", error).into())
    }
}
#[async_trait::async_trait]
impl KmsClient for MockKmsClient {
    async fn decrypt_master_key(
        &self,
        ciphertext: &[u8],
        _key_id: &str,
        _vendor: &str,
        _region: &str,
        _endpoint: &str,
    ) -> Result<Vec<u8>> {
        if ciphertext.len() < IV_SIZE {
            return Err(Error::decode("ciphertext too short").into());
        }
        let key = std::array::from_fn::<_, 32, _>(|i| i as u8);
        Aes256CtrCipher
            .decrypt(&ciphertext[IV_SIZE..], &key, &ciphertext[..IV_SIZE])
            .map_err(|error| Error::decoding(error.into()))
    }
}
