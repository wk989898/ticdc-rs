    use super::*;
    #[test]
    fn actual_go_gc_wire_projection_matches_modern_and_legacy_requests() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/keyspace-gc-native.json"))
                .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 42);
        for row in rows {
            let id = row["id"].as_u64().unwrap() as u32;
            let bytes = match row["kind"].as_str().unwrap() {
                "get_state" | "list_barriers" => pdpb::GetGcStateRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    exclude_gc_barriers: row["kind"] == "get_state",
                }
                .encode_to_vec(),
                "set_barrier" => pdpb::SetGcBarrierRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    barrier_id: "owned".into(),
                    barrier_ts: 99,
                    ttl_seconds: 3600,
                }
                .encode_to_vec(),
                "delete_barrier" => pdpb::DeleteGcBarrierRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    barrier_id: "owned".into(),
                }
                .encode_to_vec(),
                "legacy_set" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"owned".to_vec(),
                    safe_point: 99,
                    ttl: 3600,
                }
                .encode_to_vec(),
                "legacy_min" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"_reserved_get_min_ssp".to_vec(),
                    safe_point: 0,
                    ttl: 1,
                }
                .encode_to_vec(),
                "legacy_delete" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"owned".to_vec(),
                    safe_point: 0,
                    ttl: -1,
                }
                .encode_to_vec(),
                other => panic!("unknown GC oracle row {other}"),
            };
            let hex = row["bytes"].as_str().unwrap();
            let expected = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            // Field order is not part of the protobuf wire contract. Go's
            // gogo generator emits the oneof last; Prost sorts by tag.
            // Decode the actual Go bytes, preserving every projected field
            // and oneof presence, before comparing canonical encodings.
            let expected = match row["kind"].as_str().unwrap() {
                "get_state" | "list_barriers" => {
                    pdpb::GetGcStateRequest::decode(expected.as_slice())
                        .unwrap()
                        .encode_to_vec()
                }
                "set_barrier" => pdpb::SetGcBarrierRequest::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
                "delete_barrier" => pdpb::DeleteGcBarrierRequest::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
                _ => pdpb::UpdateServiceSafePointV2Request::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
            };
            assert_eq!(bytes, expected, "{row}");
        }
    }
