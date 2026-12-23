//! Configuration and byte formats from the pinned TiCDC encryption package.
pub(crate) mod sorter;
pub mod cipher;
pub mod client;
mod config;
pub mod format;
pub mod metadata;

pub use config::{AwsKmsConfig, Config, GcpKmsConfig, KmsConfig};

pub use cipher::{generate_iv, Aes256CtrCipher, Cipher};

pub use client::{StoreDiscovery, TiKvEncryptionHttpClient};
pub use metadata::{DataKey, EncryptionEpoch, EncryptionMeta, MasterKey};

pub mod kms;
