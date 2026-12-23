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
