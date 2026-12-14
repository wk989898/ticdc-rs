    use super::*;
    use prost::Message;

    #[test]
    fn actual_go_gc_policy_and_member_projection_match() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/keyspace-visibility-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 37);
        for row in rows {
            let actual = if row["config"].is_null() {
                false
            } else {
                let meta = KeyspaceMeta {
                    config: serde_json::from_value(row["config"].clone()).unwrap(),
                    ..Default::default()
                };
                keyspace_level_gc(&meta)
            };
            assert_eq!(actual, row["keyspace_level_gc"].as_bool().unwrap(), "{row}");
        }
        let hex = fixture["members_response_hex"].as_str().unwrap();
        let bytes: Vec<_> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let response = pdpb::GetMembersResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(response.header.unwrap().cluster_id, 42);
        assert_eq!(response.members.len(), 2);
        assert_eq!(
            response.members[0].client_urls,
            vec!["http://127.0.0.1:2379"]
        );
        assert_eq!(
            response.members[1].client_urls,
            vec!["https://127.0.0.1:2479"]
        );
        assert_eq!(
            response.leader.unwrap().client_urls,
            vec!["http://127.0.0.1:2379"]
        );
    }

    #[test]
    fn metadata_groups_require_valid_identity_addresses_and_independent_gc() {
        for (group, gc, addresses, valid) in [
            (
                "group-a",
                "keyspace_level",
                Some(" , http://127.0.0.1:2379 , "),
                true,
            ),
            ("a_2", "keyspace_level", Some("one:2379,two:2379"), true),
            ("0", "keyspace_level", Some("one:2379"), false),
            ("123", "keyspace_level", Some("one:2379"), false),
            ("", "keyspace_level", Some("one:2379"), false),
            ("a/b", "keyspace_level", Some("one:2379"), false),
            ("g", "unified", Some("one:2379"), false),
            ("g", "keyspace_level", None, false),
            ("g", "keyspace_level", Some(" , , "), false),
        ] {
            let mut meta = KeyspaceMeta::default();
            meta.config
                .insert("meta_service_group_id".into(), group.into());
            meta.config.insert("gc_management_type".into(), gc.into());
            if let Some(addresses) = addresses {
                meta.config
                    .insert("meta_service_group_addrs".into(), addresses.into());
            }
            let result = group_endpoints(&meta);
            assert_eq!(result.is_ok(), valid, "{group} {gc} {addresses:?}");
            if valid {
                assert!(!result.unwrap().unwrap().iter().any(|s| s.trim().is_empty()));
            }
        }
    }
