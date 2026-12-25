    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use prost::Message;

    fn roundtrip<T: Message + Default>(bytes: &[u8]) {
        let value = T::decode(bytes).unwrap();
        assert_eq!(value.encode_to_vec(), bytes);
    }
    #[test]
    fn native_unsafe_binding_and_lock_protocol_projection() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/unsafe-native.json")).unwrap();
        let bindings = fixture["bindings"].as_array().unwrap();
        assert_eq!(bindings.len(), 48);
        for case in bindings {
            let raw = case["input"].as_str().unwrap().as_bytes();
            let actual = if case["kind"] == "resolve" {
                crate::config_binding::bind_unsafe_lock(raw)
            } else {
                crate::config_binding::bind_upstream(raw)
            };
            assert_eq!(actual.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if let Ok(value) = actual {
                assert_eq!(value, case["value"], "{case}");
            }
        }
        let cases = fixture["wire"].as_array().unwrap();
        assert_eq!(cases.len(), 60);
        for case in cases {
            let bytes = STANDARD.decode(case["bytes"].as_str().unwrap()).unwrap();
            match case["kind"].as_str().unwrap() {
                "scan_request" => roundtrip::<kv::ScanLockRequest>(&bytes),
                "scan_response" => roundtrip::<kv::ScanLockResponse>(&bytes),
                "status_request" => roundtrip::<kv::CheckTxnStatusRequest>(&bytes),
                "status_response" => roundtrip::<kv::CheckTxnStatusResponse>(&bytes),
                "secondary_request" => roundtrip::<kv::CheckSecondaryLocksRequest>(&bytes),
                "secondary_response" => roundtrip::<kv::CheckSecondaryLocksResponse>(&bytes),
                "resolve_request" => roundtrip::<kv::ResolveLockRequest>(&bytes),
                "resolve_response" => roundtrip::<kv::ResolveLockResponse>(&bytes),
                "pessimistic_request" => roundtrip::<kv::PessimisticRollbackRequest>(&bytes),
                "pessimistic_response" => roundtrip::<kv::PessimisticRollbackResponse>(&bytes),
                "region_id_request" => roundtrip::<crate::pdpb::GetRegionByIdRequest>(&bytes),
                "shared" => {
                    roundtrip::<kv::LockInfo>(&bytes);
                    let wrapper = kv::LockInfo::decode(bytes.as_slice()).unwrap();
                    let expected = wrapper.shared_lock_infos.clone();
                    assert_eq!(flatten(vec![wrapper]).unwrap(), expected);
                }
                other => panic!("unknown native case {other}"),
            }
        }
    }
    #[test]
    fn progress_repair_advances_past_a_truncated_shared_key() {
        let wrapper = kv::LockInfo {
            lock_type: 7,
            shared_lock_infos: (0..PAGE)
                .map(|i| kv::LockInfo {
                    key: b"read".to_vec(),
                    lock_type: 8,
                    lock_version: i as u64 + 1,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let page = flatten(vec![wrapper]).unwrap();
        assert!(!page.iter().any(blocks_progress));
        assert_eq!(progress_cursor(&page, b"z"), Some(b"read\0".to_vec()));
        assert_eq!(progress_cursor(&page, b"read\0"), None);
        assert_eq!(progress_cursor(&page[..PAGE - 1], b""), None);
        for op in [0, 1, 2, 4, 5, 8] {
            assert_eq!(
                blocks_progress(&kv::LockInfo {
                    lock_type: op,
                    ..Default::default()
                }),
                matches!(op, 0 | 1 | 4)
            );
        }
    }

    #[test]
    fn active_locks_expire_at_physical_time_and_shared_holders_keep_their_identity() {
        let start = (1000 << 18) | 123;
        assert!(!expired(start, 100, 1099 << 18));
        assert!(expired(start, 100, 1100 << 18));
        assert!(!expired(start, 0, 999 << 18));
        assert!(expired(start, 0, 1000 << 18));
        assert!(!expired(start, u64::MAX, 2000 << 18));
        assert!(flatten(vec![kv::LockInfo {
            lock_type: 7,
            ..Default::default()
        }])
        .is_err());
        assert!(flatten(vec![kv::LockInfo {
            is_txn_file: true,
            ..Default::default()
        }])
        .is_err());
        assert!(pessimistic(&kv::LockInfo {
            lock_type: 8,
            ..Default::default()
        }));
        assert!(!pessimistic(&kv::LockInfo {
            lock_type: 2,
            ..Default::default()
        }));
    }
