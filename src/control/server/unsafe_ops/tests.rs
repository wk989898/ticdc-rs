    use super::*;
    #[test]
    fn native_metadata_omits_empty_fields_and_replaces_invalid_bytes() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/unsafe-native.json")).unwrap();
        let cases = fixture["metadata"].as_array().unwrap();
        assert_eq!(cases.len(), 6);
        for case in cases {
            let key = STANDARD
                .decode(case["key_bytes"].as_str().unwrap())
                .unwrap();
            let value = STANDARD
                .decode(case["value_bytes"].as_str().unwrap())
                .unwrap();
            assert_eq!(metadata_entry(&key, &value), case["value"], "{case}");
        }
    }
    #[test]
    fn unsafe_gc_cleanup_does_not_cross_controller_source_or_etcd_group() {
        let controllers = BTreeSet::from(["controller".into()]);
        let fence = crate::gc_scope::Fence {
            group: 11,
            owner: 20,
            revision: 30,
        };
        for feed in [
            "1:managed:controller:feed",
            "1:managed:controller:feed/table/42",
            "1:managed:controller:feed:resuming:attempt",
            "1:creating:controller:feed:attempt",
        ] {
            assert!(selected_service(&fence.service(feed), 1, 11, &controllers));
        }
        for feed in [
            "2:managed:controller:feed",
            "1:managed:controller2:feed",
            "1:managed:other:feed",
            "1:creating:other:feed:attempt",
            "standalone",
        ] {
            assert!(!selected_service(&fence.service(feed), 1, 11, &controllers));
        }
        assert!(!selected_service(
            &fence.service("1:managed:controller:feed"),
            1,
            12,
            &controllers
        ));
        assert!(!selected_service(
            "ticdc-rs:1:managed:controller:feed",
            1,
            11,
            &controllers
        ));
    }
