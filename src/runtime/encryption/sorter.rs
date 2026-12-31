//! Per-keyspace protection for disposable sorter records. Keep retired keys
//! with the live store so a reader can finish a snapshot across key rotation.
use super::{
    cipher::IV_SIZE,
    format,
    kms::{self, KmsClient},
    Aes256CtrCipher, Cipher, Config, EncryptionMeta, TiKvEncryptionHttpClient,
};
use crate::compat::collections::BTreeMap;
use crate::source::Pd;
use anyhow::{ensure, Context, Result};
use aws_lc_rs::{
    aead::{Aad, Nonce, RandomizedNonceKey, AES_256_GCM, NONCE_LEN},
    hkdf,
};
use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

const PREFIX: &[u8] = b"\xffSRC\x04";
pub(crate) struct Manager {
    kms: kms::Client,
    refresh: Duration,
}

impl Manager {
    pub(crate) fn new(config: Config) -> Result<Self> {
        let nanos = config.meta_refresh_interval.min(config.meta_cache_ttl);
        ensure!(nanos > 0, "encryption metadata intervals must be positive");
        Ok(Self {
            kms: kms::Client::new(Some(config))?,
            refresh: Duration::from_nanos(nanos as u64),
        })
    }

    pub(crate) async fn bind(self: &Arc<Self>, pd: &Pd) -> Result<Option<Session>> {
        let Some(space) = pd.keyspace_meta() else {
            return Ok(None);
        };
        let Some(config) = space.config.get("encryption") else {
            return Ok(None);
        };
        let config: serde_json::Value = serde_json::from_str(config)?;
        if !config["enabled"]
            .as_bool()
            .context("missing keyspace encryption flag")?
        {
            return Ok(None);
        }
        let session = Session {
            manager: self.clone(),
            keyspace: space.id,
            client: tokio::sync::Mutex::new(TiKvEncryptionHttpClient::new(pd.clone())?),
            salt: rand::random(),
            keys: RwLock::new(Keys::default()),
        };
        // Fail before accepting events, including DDL, when KMS is unavailable.
        Box::pin(session.refresh()).await?;
        Ok(Some(session))
    }
}

#[derive(Default)]
struct Keys {
    current: u32,
    loaded: Option<Instant>,
    values: BTreeMap<u32, RandomizedNonceKey>,
}

pub(crate) struct Session {
    manager: Arc<Manager>,
    keyspace: u32,
    client: tokio::sync::Mutex<TiKvEncryptionHttpClient>,
    salt: [u8; 32],
    keys: RwLock<Keys>,
}

impl Session {
    async fn refresh(&self) -> Result<()> {
        let mut client = self.client.lock().await;
        let meta = client.get_keyspace_encryption_meta(self.keyspace).await?;
        ensure!(
            meta.keyspace_id == self.keyspace,
            "sorter keyspace metadata mismatch"
        );
        let id = meta.current.data_key_id;
        format::encode_data_key_id_24be(id)?;
        let key = load_key(&self.manager.kms, &meta, &self.salt).await?;
        let mut keys = self.keys.write().unwrap();
        keys.values.insert(id, key);
        keys.current = id;
        keys.loaded = Some(Instant::now());
        Ok(())
    }

    // Store has a single writer. Readers only take the synchronous read lock.
    pub(crate) async fn seal(&self, bytes: Vec<u8>) -> Result<Vec<u8>> {
        let loaded = self.keys.read().unwrap().loaded;
        if loaded.is_none_or(|time| time.elapsed() >= self.manager.refresh) {
            Box::pin(self.refresh()).await?;
        }
        self.keys.read().unwrap().seal(bytes)
    }

    pub(crate) fn open(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        self.keys.read().unwrap().open(bytes)
    }
}

// TiKV wraps the data key with AES-CTR. Current payloads include an IV and
// method byte. Legacy payloads consist of just the encrypted key.
async fn load_key(
    kms: &dyn KmsClient,
    meta: &EncryptionMeta,
    salt: &[u8],
) -> Result<RandomizedNonceKey> {
    let master = &meta.master_key;
    let key = Zeroizing::new(
        kms.decrypt_master_key(
            &master.ciphertext,
            &master.cmek_id,
            &master.vendor,
            &master.region,
            &master.endpoint,
        )
        .await
        .context("sorter KMS key unavailable")?,
    );
    ensure!(key.len() == 32, "invalid master key length");
    let id = meta.current.data_key_id;
    let wrapped = &meta
        .data_keys
        .get(&id)
        .context("missing sorter data key")?
        .ciphertext;
    let (iv, data, offset) = match wrapped.len() {
        33 | 41 | 49 => (&wrapped[..IV_SIZE], &wrapped[IV_SIZE..], 1),
        16 | 24 | 32 => (&[0; IV_SIZE][..], wrapped.as_slice(), 0),
        _ => anyhow::bail!("invalid wrapped data key length"),
    };
    let data = Zeroizing::new(Aes256CtrCipher.decrypt(data, &key, iv)?);
    // Derive a separate key for this disposable store. No session key or salt
    // needs to survive a restart, which always rebuilds the store from TiKV.
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(&data[offset..]);
    let mut derived = Zeroizing::new([0u8; 32]);
    prk.expand(
        &[
            b"ticdc-rs/sorter",
            &meta.keyspace_id.to_be_bytes(),
            &id.to_be_bytes(),
        ],
        &AES_256_GCM,
    )
    .and_then(|okm| okm.fill(&mut *derived))
    .map_err(|_| anyhow::anyhow!("derive sorter key"))?;
    RandomizedNonceKey::new(&AES_256_GCM, &*derived)
        .map_err(|_| anyhow::anyhow!("initialize sorter key"))
}

impl Keys {
    fn seal(&self, mut data: Vec<u8>) -> Result<Vec<u8>> {
        let id = format::encode_data_key_id_24be(self.current)?;
        let header = format::encode_encrypted_data(&[], self.current as u8, &id.0)?;
        let key = self
            .values
            .get(&self.current)
            .context("missing current sorter key")?;
        let nonce = key
            .seal_in_place_append_tag(Aad::from(&header), &mut data)
            .map_err(|_| anyhow::anyhow!("encrypt sorter row"))?;
        Ok([PREFIX, &header, nonce.as_ref(), &data].concat())
    }

    fn open(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let raw = bytes
            .strip_prefix(PREFIX)
            .context("expected encrypted sorter row")?;
        let (version, id, body) = format::decode_encrypted_data(raw)?;
        let id = format::decode_data_key_id_24be(&id.0)?;
        ensure!(
            version != 0 && version == id as u8,
            "invalid sorter key version"
        );
        let key = self.values.get(&id).context("unknown sorter key")?;
        let (nonce, ciphertext) = body
            .split_at_checked(NONCE_LEN)
            .context("truncated sorter nonce")?;
        let nonce = Nonce::try_assume_unique_for_key(nonce)
            .map_err(|_| anyhow::anyhow!("invalid sorter nonce"))?;
        let mut data = ciphertext.to_vec();
        let len = key
            .open_in_place(nonce, Aad::from(&raw[..format::HEADER_SIZE]), &mut data)
            .map_err(|_| anyhow::anyhow!("authenticate sorter row"))?
            .len();
        data.truncate(len);
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::{kms::MockKmsClient, DataKey, EncryptionEpoch, MasterKey};

    fn metadata(id: u32, legacy: bool) -> EncryptionMeta {
        let master = [7; 32];
        let mut key = vec![42; 32];
        let mut wrapped = Vec::new();
        if !legacy {
            wrapped.extend([8; IV_SIZE]);
            key.insert(0, 4);
        }
        let iv = if legacy { &[0; IV_SIZE][..] } else { &wrapped };
        let encrypted = Aes256CtrCipher.encrypt(&key, &master, iv).unwrap();
        wrapped.extend(encrypted);
        EncryptionMeta {
            keyspace_id: 12,
            current: EncryptionEpoch {
                data_key_id: id,
                ..Default::default()
            },
            master_key: MasterKey {
                ciphertext: MockKmsClient.encrypt_master_key(&master).unwrap(),
                ..Default::default()
            },
            data_keys: BTreeMap::from([(
                id,
                DataKey {
                    ciphertext: wrapped,
                },
            )]),
            history: vec![],
        }
    }

    #[tokio::test]
    async fn sorter_records_survive_key_rotation_and_reject_corruption() {
        let mut keys = Keys::default();
        let row = b"pending row".to_vec();
        let mut records = vec![];
        for (id, legacy) in [(1, true), (257, false)] {
            let meta = metadata(id, legacy);
            keys.current = id;
            keys.values
                .insert(id, load_key(&MockKmsClient, &meta, &[2; 32]).await.unwrap());
            let mut encoded = keys.seal(row.clone()).unwrap();
            assert_ne!(encoded, keys.seal(row.clone()).unwrap());
            assert_eq!(keys.open(&encoded).unwrap(), row);
            records.push(encoded.clone());
            *encoded.last_mut().unwrap() ^= 1;
            assert!(keys.open(&encoded).is_err());
            assert!(keys.open(&encoded[..10]).is_err());
        }
        assert!(keys.open(&row).is_err());
        for record in records {
            assert_eq!(keys.open(&record).unwrap(), row);
        }
    }

    #[tokio::test]
    async fn sorter_keys_are_scoped_to_the_store_and_keyspace() {
        let mut meta = metadata(3, false);
        let kms = MockKmsClient;
        let mut keys = Keys {
            current: 3,
            ..Default::default()
        };
        keys.values
            .insert(3, load_key(&kms, &meta, &[1; 32]).await.unwrap());
        let row = keys.seal(vec![1, 2, 3]).unwrap();
        keys.values
            .insert(3, load_key(&kms, &meta, &[2; 32]).await.unwrap());
        assert!(keys.open(&row).is_err());
        meta.keyspace_id += 1;
        keys.values
            .insert(3, load_key(&kms, &meta, &[1; 32]).await.unwrap());
        assert!(keys.open(&row).is_err());
        meta.data_keys.get_mut(&3).unwrap().ciphertext.truncate(8);
        assert!(load_key(&kms, &meta, &[1; 32]).await.is_err());
    }
}
