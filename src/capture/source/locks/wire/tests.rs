    use super::*;
    #[test]
    fn errors_and_all_lock_keys_are_scoped_before_decisions() {
        let scope = Codec::txn(1).unwrap();
        let foreign = Codec::txn(2).unwrap();
        let lock = kv::LockInfo {
            key: scope.encode_key(b"s").into_owned(),
            primary_lock: scope.encode_key(b"p").into_owned(),
            secondaries: vec![scope.encode_key(b"s").into_owned()],
            ..Default::default()
        };
        let mut valid = lock.clone();
        decode_lock(scope, &mut valid).unwrap();
        assert_eq!(
            (&valid.key, &valid.primary_lock, &valid.secondaries),
            (&b"s".to_vec(), &b"p".to_vec(), &vec![b"s".to_vec()])
        );
        for n in 0..3 {
            let mut bad = lock.clone();
            let key = foreign.encode_key(b"s").into_owned();
            match n {
                0 => bad.key = key,
                1 => bad.primary_lock = key,
                _ => bad.secondaries[0] = key,
            }
            assert!(decode_lock(scope, &mut bad.clone()).is_err());
            for mut error in [
                kv::KeyError {
                    locked: Some(bad.clone()),
                    ..Default::default()
                },
                kv::KeyError {
                    primary_mismatch: Some(kv::PrimaryMismatch {
                        lock_info: Some(bad.clone()),
                    }),
                    ..Default::default()
                },
            ] {
                assert!(decode_key_error(scope, &mut error).is_err());
            }
        }
        let mut missing = kv::KeyError {
            txn_not_found: Some(kv::TxnNotFound {
                start_ts: 1,
                primary_key: foreign.encode_key(b"p").into_owned(),
            }),
            ..Default::default()
        };
        assert!(decode_key_error(scope, &mut missing).is_err());
        let mut unknown = Some(kv::KeyError::default());
        decode_error(scope, &mut unknown).unwrap();
        assert!(unknown.is_some());
    }
