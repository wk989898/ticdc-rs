use super::*;
use crate::{
    claim_check::{Reader, Spec},
    open::decoder::Scalar,
};
use serde_json::json;
use std::path::PathBuf;

async fn directory() -> PathBuf {
    let root = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("rust-canal-reader-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir(&root).await.unwrap();
    root
}
fn capture(decoder: &mut Decoder, bytes: &[u8]) -> DmlMessage {
    decoder.add_key_value(&[], bytes).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
    let message = decoder.next_dml_message().unwrap();
    assert_eq!(decoder.has_next().unwrap(), None);
    message
}

#[tokio::test]
async fn original_compressed_claim_packets_materialize_retained_native_file_bytes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-claim-consumer-native.json"
    ))
    .unwrap();
    let root = directory().await;
    let (mut events, mut fields) = (0, 0);
    for (input, native) in fixture["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .zip(fixture["records"].as_array().unwrap())
    {
        let name = input["location"]
            .as_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap();
        let bytes: Vec<u8> = serde_json::from_value(input["claim_bytes"].clone()).unwrap();
        tokio::fs::write(root.join(name), bytes).await.unwrap();
        let reader = Arc::new(
            Reader::open(
                Spec {
                    storage_uri: format!("file://{}", root.display()),
                    raw_value: input["raw_value"].as_bool().unwrap(),
                },
                1 << 20,
            )
            .await
            .unwrap(),
        );
        let mut decoder = Decoder::with_claim_check(
            true,
            Compression::Snappy,
            1 << 20,
            SharedTables::default(),
            Some(reader),
        )
        .unwrap();
        let packet: Vec<u8> = serde_json::from_value(input["bytes"].clone()).unwrap();
        let message = capture(&mut decoder, &packet);
        let desc = &native["descriptor"];
        assert_eq!(message.table_id, desc["table_id"].as_i64().unwrap());
        assert_eq!(message.commit_ts, desc["commit_ts"].as_u64().unwrap());
        assert_eq!(message.schema, desc["schema"].as_str().unwrap());
        assert_eq!(message.table, desc["table"].as_str().unwrap());
        assert!(message.materialize().is_err());
        let event = message.materialize_async().await.unwrap();
        let expected = &native["event"];
        assert_eq!(event.table_id, expected["table_id"].as_i64().unwrap());
        assert_eq!(event.commit_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(event.schema, expected["schema"].as_str().unwrap());
        assert_eq!(event.table, expected["table"].as_str().unwrap());
        assert_eq!(event.table_info(), &expected["table_info"]);
        assert_eq!(event.kind, RowKind::Insert);
        assert!(event.before.is_none());
        let actual = event.columns.as_ref().unwrap();
        let expected = expected["rows"][0]["after"].as_array().unwrap();
        assert_eq!(actual.len(), expected.len());
        for ((column, expected), metadata) in
            actual.iter().zip(expected).zip(&event.metadata.fields)
        {
            assert_eq!(column.name, expected["name"].as_str().unwrap());
            assert_eq!(Some(column.mysql_type), expected["tp"].as_u64());
            assert_eq!(Some(column.flags), expected["flags"].as_u64());
            assert_eq!(
                super::stream_tests::scalar(&column.value, metadata.length),
                expected["value"],
                "{}",
                column.name
            );
            fields += 1;
        }
        let again = message.materialize_async().await.unwrap();
        assert!(Arc::ptr_eq(&event.metadata, &again.metadata));
        events += 1;
    }
    assert_eq!((events, fields), (3, 150));
    tokio::fs::remove_dir_all(root).await.unwrap();
    println!("CANAL_NATIVE_CLAIM_RETRIEVAL 3 original compressed packets;150 native typed fields;raw and wrapped;historical file identity unproven");
}

#[tokio::test]
async fn lazy_claim_resolution_uses_inner_metadata_and_reports_io_and_format_errors() {
    let root = directory().await;
    for compression in [Compression::None, Compression::Snappy, Compression::Lz4] {
        for raw_value in [false, true] {
            let spec = Spec {
                storage_uri: format!("file://{}", root.display()),
                raw_value,
            };
            let reader = Arc::new(Reader::open(spec, 4096).await.unwrap());
            let mut decoder = Decoder::with_claim_check(
                true,
                compression,
                4096,
                SharedTables::default(),
                Some(reader),
            )
            .unwrap();
            let mut outer = json!({"database":"outer","table":"reference","type":"INSERT",
                "_tidb":{"commitTs":1,"claimCheckLocation":"s3://ignored/payload.bin"}});
            let outer_bytes = compression
                .encode(serde_json::to_vec(&outer).unwrap())
                .unwrap();
            let message = capture(&mut decoder, &outer_bytes);
            assert!(message.materialize_async().await.is_err()); // Missing file: read is lazy.
            let inner = json!({"database":"inner","table":"row","type":"DELETE","pkNames":["id"],
                "mysqlType":{"id":"int"},"data":[{"id":"42"}],"_tidb":{"commitTs":200}});
            let encode = |raw: Vec<u8>| {
                let bytes = compression.encode(raw).unwrap();
                if raw_value {
                    bytes
                } else {
                    serde_json::to_vec(&json!({"value":bytes})).unwrap()
                }
            };
            tokio::fs::write(
                root.join("payload.bin"),
                encode(serde_json::to_vec(&inner).unwrap()),
            )
            .await
            .unwrap();
            // Move the decoder to an unrelated ordinary message before resolving the first.
            capture(
                &mut decoder,
                &compression
                    .encode(
                        serde_json::to_vec(&json!({
                "database":"later","table":"row","type":"INSERT","_tidb":{"commitTs":300}}))
                        .unwrap(),
                    )
                    .unwrap(),
            );
            let event = message.materialize_async().await.unwrap();
            assert_eq!(
                (
                    message.schema.as_str(),
                    message.table.as_str(),
                    message.commit_ts,
                    message.kind
                ),
                ("outer", "reference", 1, RowKind::Insert)
            );
            assert_eq!(
                (
                    event.schema.as_str(),
                    event.table.as_str(),
                    event.commit_ts,
                    event.kind
                ),
                ("inner", "row", 200, RowKind::Delete)
            );
            assert_eq!(event.before.as_ref().unwrap()[0].value, Scalar::Signed(42));
            // A second claim follows the same backend, despite its different URI prefix.
            outer["_tidb"]["claimCheckLocation"] = json!("file:///elsewhere/payload.bin");
            tokio::fs::write(
                root.join("nested.bin"),
                encode(serde_json::to_vec(&outer).unwrap()),
            )
            .await
            .unwrap();
            outer["_tidb"]["claimCheckLocation"] = json!("nested.bin");
            let nested = capture(
                &mut decoder,
                &compression
                    .encode(serde_json::to_vec(&outer).unwrap())
                    .unwrap(),
            );
            assert_eq!(nested.materialize_async().await.unwrap().commit_ts, 200);
            for invalid in [b"{}".as_slice(), b"null", b"{} {}", b"[]", b"{"] {
                tokio::fs::write(root.join("payload.bin"), encode(invalid.to_vec()))
                    .await
                    .unwrap();
                assert!(message.materialize_async().await.is_err());
            }
            // Bounded recursion and bounded decompression both fail without schema mutation.
            tokio::fs::write(
                root.join("nested.bin"),
                encode(serde_json::to_vec(&outer).unwrap()),
            )
            .await
            .unwrap();
            assert!(nested
                .materialize_async()
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("nesting limit"));
            tokio::fs::write(root.join("payload.bin"), encode(vec![b' '; 8192]))
                .await
                .unwrap();
            assert!(message.materialize_async().await.is_err());
            tokio::fs::remove_file(root.join("payload.bin"))
                .await
                .unwrap();
        }
    }
    tokio::fs::remove_dir_all(root).await.unwrap();
}
