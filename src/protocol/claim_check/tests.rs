    use super::*;
    use crate::large_message::{Compression, TooLarge, RECORD_OVERHEAD};
    use std::io::Read;

    fn decode(bytes: &[u8], compression: Compression) -> Value {
        let raw = match compression {
            Compression::None => bytes.to_vec(),
            Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
            Compression::Lz4 => {
                let mut raw = Vec::new();
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut raw)
                    .unwrap();
                raw
            }
        };
        let mut value: Value = serde_json::from_slice(&raw).unwrap();
        value["ts"] = json!(0);
        if value["_tidb"]["claimCheckLocation"].is_string() {
            value["_tidb"]["claimCheckLocation"] = json!("$CLAIM");
        }
        value
    }
    fn object_value(bytes: &[u8], raw: bool) -> Vec<u8> {
        if raw {
            return bytes.to_vec();
        }
        let value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(value["key"].is_null());
        STANDARD.decode(value["value"].as_str().unwrap()).unwrap()
    }
    fn directory() -> PathBuf {
        let root = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("rust-claim-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        root
    }
    #[tokio::test]
    async fn native_go_objects_raw_values_references_and_error_publication_order() {
        let data: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/canal-claim-native.json"))
                .unwrap();
        assert_eq!(data["cases"].as_array().unwrap().len(), 324);
        let root = directory();
        for (number, case) in data["cases"].as_array().unwrap().iter().enumerate() {
            let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
            let spec = Spec {
                storage_uri: format!("file://{}", root.display()),
                raw_value: case["raw_value"].as_bool().unwrap(),
            };
            let table = crate::codec::Table::from_value_mode(
                &data["tables"][case["mode"].as_str().unwrap()],
                "large",
                "items",
                true,
            )
            .unwrap();
            let config = crate::canal::Config {
                enable_tidb_extension: true,
                large_message: Some(crate::large_message::Spec {
                    compression: method,
                    handle_key_only: false,
                    claim_check: Some(spec.clone()),
                }),
                ..Default::default()
            };
            let limit = case["limit"].as_u64().unwrap() as usize;
            let message = crate::canal::row(
                &table,
                470232271403876354,
                case["after"].as_array().map(Vec::as_slice),
                case["before"].as_array().map(Vec::as_slice),
                &config,
                limit,
            )
            .unwrap();
            assert_eq!(
                message.claim.is_some(),
                case.get("object").is_some(),
                "case {number}"
            );
            if let Some(claim) = &message.claim {
                assert!(valid_name(&claim.name));
                assert_eq!(
                    uuid::Uuid::parse_str(&claim.name[..36])
                        .unwrap()
                        .get_version(),
                    Some(uuid::Version::Random)
                );
                assert_eq!(claim.location, spec.location(&claim.name).unwrap());
                assert_eq!(
                    decode(&object_value(&claim.bytes, spec.raw_value), method),
                    case["full_expected"],
                    "object {number}"
                );
                let native_object = STANDARD.decode(case["object"].as_str().unwrap()).unwrap();
                assert_eq!(
                    decode(&object_value(&native_object, spec.raw_value), method),
                    case["full_expected"]
                );
                let publisher = Publisher::open(spec).await.unwrap();
                publisher.publish(claim).await.unwrap();
                assert_eq!(
                    tokio::fs::read(root.join(&claim.name)).await.unwrap(),
                    claim.bytes
                );
            }
            let checked = crate::canal::check_reference(&message, limit);
            assert_eq!(checked.is_err(), case["error"] == true, "case {number}");
            if let Err(error) = checked {
                assert!(error.is::<TooLarge>());
                assert!(message.claim.is_some());
            } else {
                assert!(message.value.len() + RECORD_OVERHEAD <= limit);
                let mut expected = case["expected"].clone();
                if expected["_tidb"]["claimCheckLocation"].is_string() {
                    expected["_tidb"]["claimCheckLocation"] = json!("$CLAIM");
                }
                assert_eq!(
                    decode(&message.value, method),
                    expected,
                    "reference {number}"
                );
            }
        }
        assert!(!std::fs::read_dir(&root).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".pending")));
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn native_backend_uri_and_legacy_large_policy_bindings() {
        let data: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/canal-claim-native.json"))
                .unwrap();
        for case in data["uris"].as_array().unwrap() {
            let spec = Spec {
                storage_uri: case["raw"].as_str().unwrap().into(),
                raw_value: false,
            };
            let expected = case["location"].as_str().unwrap().replace(
                data["cwd"].as_str().unwrap(),
                std::env::current_dir().unwrap().to_str().unwrap(),
            );
            assert_eq!(
                spec.location("11111111-1111-4111-8111-111111111111.json")
                    .unwrap(),
                expected,
                "{case}"
            );
        }
        let legacy = json!({"compression":"snappy","handle_key_only":true});
        let spec: crate::large_message::Spec = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(serde_json::to_value(spec).unwrap(), legacy);
    }
    #[tokio::test]
    #[ignore = "requires a disposable S3 bucket via TEST_CLAIM_S3_URI"]
    async fn real_s3_claim_publication_is_conditional_and_preserves_native_bytes() {
        let storage_uri = std::env::var("TEST_CLAIM_S3_URI").unwrap();
        for raw_value in [false, true] {
            let spec = Spec {
                storage_uri: storage_uri.clone(),
                raw_value,
            };
            let publisher = Publisher::open(spec.clone()).await.unwrap();
            let mut claim = spec
                .prepare(&Message {
                    key: Vec::new(),
                    value: b"complete compressed message bytes".to_vec(),
                    claim: None,
                    tombstone: false,
                    ..Default::default()
                })
                .unwrap();
            publisher.publish(&claim).await.unwrap();
            publisher.publish(&claim).await.unwrap();
            let Backend::Object { store, prefix, .. } = &publisher.backend else {
                panic!("not S3")
            };
            let path = ObjectPath::parse(if prefix.is_empty() {
                claim.name.clone()
            } else {
                format!("{prefix}/{}", claim.name)
            })
            .unwrap();
            let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(stored.as_ref(), claim.bytes);
            assert!(!claim.location.contains('?'));
            if !raw_value {
                let wrapper: Value = serde_json::from_slice(&stored).unwrap();
                assert!(wrapper["key"].is_null());
                assert_eq!(
                    STANDARD.decode(wrapper["value"].as_str().unwrap()).unwrap(),
                    b"complete compressed message bytes"
                );
            }
            claim.bytes = b"must never replace a published object".to_vec();
            assert!(publisher.publish(&claim).await.is_err());
            assert_eq!(
                store.get(&path).await.unwrap().bytes().await.unwrap(),
                stored
            );
            // Keep these objects in the owned test bucket for independent inspection.
        }
    }
    #[tokio::test]
    async fn publication_is_idempotent_and_never_replaces_an_existing_reference() {
        let root = directory();
        let spec = Spec {
            storage_uri: format!("file://{}", root.display()),
            raw_value: true,
        };
        let publisher = Publisher::open(spec.clone()).await.unwrap();
        let mut claim = spec
            .prepare(&Message {
                key: Vec::new(),
                value: b"complete original message".to_vec(),
                claim: None,
                tombstone: false,
                ..Default::default()
            })
            .unwrap();
        publisher.publish(&claim).await.unwrap();
        publisher.publish(&claim).await.unwrap();
        claim.bytes = b"a different message".to_vec();
        assert!(publisher.publish(&claim).await.is_err());
        assert_eq!(
            std::fs::read(root.join(&claim.name)).unwrap(),
            b"complete original message"
        );
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }
