use super::*;

#[test]
fn wrapper_byte_slices_match_native_go_acceptance_and_values() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-claim-consumer-native.json"
    ))
    .unwrap();
    let cases = fixture["wrapper_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 15);
    for case in cases {
        let result = serde_json::from_str::<Envelope>(case["input"].as_str().unwrap());
        assert_eq!(
            result.is_ok(),
            case["accepted"].as_bool().unwrap(),
            "{case}"
        );
        if let Ok(value) = result {
            assert_eq!(json!(value.0), case["value"], "{case}");
        }
    }
    println!("CANAL_CLAIM_WRAPPER 15 native Go byte-slice cases");
}

#[tokio::test]
async fn file_and_object_reads_obey_configured_backend_basename_and_size_limit() {
    let root = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("rust-claim-reader-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir(&root).await.unwrap();
    for raw_value in [false, true] {
        let payload = b"external data";
        let bytes = if raw_value {
            payload.to_vec()
        } else {
            serde_json::to_vec(&json!({"key":null,"value":STANDARD.encode(payload)})).unwrap()
        };
        tokio::fs::write(root.join("arbitrary%2Fname.bin"), &bytes)
            .await
            .unwrap();
        let spec = Spec {
            storage_uri: format!("file://{}", root.display()),
            raw_value,
        };
        let file = Reader::open(spec.clone(), bytes.len()).await.unwrap();
        let object_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        object_store
            .put(
                &ObjectPath::parse("prefix/arbitrary%2Fname.bin").unwrap(),
                bytes.clone().into(),
            )
            .await
            .unwrap();
        let object = Reader {
            backend: Backend::Object {
                store: Arc::clone(&object_store),
                prefix: "prefix".into(),
                attributes: Attributes::new(),
            },
            raw_value,
            limit: bytes.len(),
        };
        for reader in [&file, &object] {
            assert_eq!(
                reader
                    .read("s3://another/location/arbitrary%2Fname.bin")
                    .await
                    .unwrap(),
                payload
            );
            assert!(reader.read("does-not-exist").await.is_err());
        }
        assert!(Reader::open(spec, bytes.len() - 1)
            .await
            .unwrap()
            .read("arbitrary%2Fname.bin")
            .await
            .is_err());
        let small_object = Reader {
            limit: bytes.len() - 1,
            ..object
        };
        assert!(small_object.read("arbitrary%2Fname.bin").await.is_err());
    }
    let spec = Spec {
        storage_uri: format!("file://{}", root.display()),
        raw_value: true,
    };
    assert!(Reader::open(spec.clone(), 0).await.is_err());
    assert!(Reader::open(spec, usize::MAX).await.is_err());
    tokio::fs::remove_dir_all(root).await.unwrap();
}
