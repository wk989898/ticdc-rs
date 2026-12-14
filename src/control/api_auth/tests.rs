    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::Value;

    #[test]
    fn native_basic_auth_and_configuration_contract() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/api-auth-native.json")).unwrap();
        let cases = fixture["basic"].as_array().unwrap();
        assert_eq!(cases.len(), 112);
        for case in cases {
            let raw = STANDARD.decode(case["header"].as_str().unwrap()).unwrap();
            let parsed = basic(&raw);
            assert_eq!(parsed.is_some(), case["ok"].as_bool().unwrap(), "{case}");
            if let Some((user, password)) = parsed {
                assert_eq!(
                    user,
                    STANDARD.decode(case["user"].as_str().unwrap()).unwrap(),
                    "{case}"
                );
                assert_eq!(
                    password,
                    STANDARD.decode(case["password"].as_str().unwrap()).unwrap(),
                    "{case}"
                );
            }
        }
        for case in fixture["validation"].as_array().unwrap() {
            let policy = Policy {
                required: case["required"].as_bool().unwrap(),
                allowed: serde_json::from_value(case["allowed"].clone()).unwrap_or_default(),
                ..Default::default()
            };
            assert_eq!(
                policy.validate().is_ok(),
                case["valid"].as_bool().unwrap(),
                "{case}"
            );
        }
        assert_eq!(
            denied(b"alice", "The user is not allowed."),
            fixture["disallowed"]["error_msg"].as_str().unwrap()
        );
        assert_eq!(
            denied(b"", "Empty username is not allowed."),
            fixture["empty"]["error_msg"].as_str().unwrap()
        );
    }

    #[test]
    fn legacy_metadata_reads_require_the_classic_profile_and_an_exact_read_route() {
        use crate::kernel::Kind::{Classic, Nextgen};
        let mut policy = Policy {
            required: true,
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        let detail = "/api/v2/changefeeds/example";
        assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        policy.legacy_metadata_reads = true;
        assert!(policy.permits_metadata_read(
            Classic,
            &Method::GET,
            "/api/v2/changefeeds",
            &headers
        ));
        assert!(policy.permits_metadata_read(Classic, &Method::HEAD, detail, &headers));
        assert!(!policy.permits_metadata_read(Nextgen, &Method::GET, detail, &headers));
        for (method, path) in [
            (Method::POST, "/api/v2/changefeeds"),
            (Method::PUT, detail),
            (Method::DELETE, detail),
            (Method::GET, "/api/v2/changefeeds/example/status"),
            (Method::GET, "/api/v2/changefeeds/example/synced"),
            (Method::GET, "/api/rust/changefeeds/example"),
            (Method::GET, "/api/v2/changefeedsx"),
            (Method::GET, "/api/v2/changefeeds/"),
        ] {
            assert!(
                !policy.permits_metadata_read(Classic, &method, path, &headers),
                "{method} {path}"
            );
        }
        headers.insert("authorization", "Basic Og==".parse().unwrap());
        assert!(policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        headers.append("authorization", "Basic Og==".parse().unwrap());
        assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        for header in ["Basic", "Basic dGVzdDo=", "Basic OnBhc3M=", "Bearer token"] {
            headers.insert("authorization", header.parse().unwrap());
            assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        }
    }

    #[test]
    fn native_api_authentication_route_boundaries() {
        let classic = crate::kernel::Kind::Classic;
        let writes = [
            ("POST", "/api/v2/changefeeds"),
            ("PUT", "/api/v2/changefeeds/f"),
            ("DELETE", "/api/v2/changefeeds/f"),
            ("POST", "/api/v2/changefeeds/f/pause"),
            ("POST", "/api/v2/changefeeds/f/resume"),
            ("GET", "/api/v2/changefeeds/f/synced"),
            ("POST", "/api/v2/changefeeds/f/move_table"),
            ("POST", "/api/v2/changefeeds/f/move_split_table"),
            ("POST", "/api/v2/changefeeds/f/split_table_by_region_count"),
            ("POST", "/api/v2/changefeeds/f/merge_table"),
            ("GET", "/api/v2/unsafe/metadata"),
            ("POST", "/api/v2/unsafe/resolve_lock"),
            ("DELETE", "/api/v2/unsafe/service_gc_safepoint"),
            ("PUT", "/api/v1/captures/drain"),
            ("POST", "/api/v1/changefeeds/f/tables/move_table"),
            ("POST", "/api/v1/changefeeds/f/tables/rebalance_table"),
            ("POST", "/api/rust/changefeeds"),
            ("PUT", "/api/rust/changefeeds/f/source-spans"),
        ];
        for (method, path) in writes {
            assert!(
                node_protected(&method.parse().unwrap(), path, classic),
                "{method} {path}"
            );
        }
        for version in ["v1", "v2", "rust"] {
            for (method, path) in [
                ("POST", ""),
                ("PUT", "/f"),
                ("DELETE", "/f"),
                ("POST", "/f/pause"),
                ("POST", "/f/resume"),
            ] {
                assert!(node_protected(
                    &method.parse().unwrap(),
                    &format!("/api/{version}/changefeeds{path}"),
                    classic,
                ));
            }
        }
        for path in [
            "/api/v2/status",
            "/status",
            "/api/v2/health",
            "/api/v2/captures",
            "/api/v2/changefeeds",
            "/api/v2/changefeeds/f",
            "/api/v2/changefeeds/f/tables",
            "/api/v2/changefeeds/f/get_dispatcher_count",
            "/api/v2/processors",
            "/api/v1/changefeeds/f/status",
            "/api/v2/unsafe/unknown",
            "/api/v2/changefeedsx/f",
        ] {
            assert!(!node_protected(&Method::GET, path, classic), "{path}");
        }
        assert!(!node_protected(
            &Method::POST,
            "/api/v2/owner/resign",
            classic
        ));
        assert!(!node_protected(&Method::POST, "/api/v2/tso", classic));
    }

    #[test]
    fn nextgen_delegates_stored_identity_routes_to_the_owner_router() {
        let nextgen = crate::kernel::Kind::Nextgen;
        for version in ["v2", "rust"] {
            let feed = format!("/api/{version}/changefeeds/f");
            assert!(!node_protected(&Method::DELETE, &feed, nextgen));
            assert!(!node_protected(
                &Method::POST,
                &format!("{feed}/pause"),
                nextgen
            ));
            assert!(node_protected(&Method::PUT, &feed, nextgen));
            assert!(node_protected(
                &Method::POST,
                &format!("{feed}/resume"),
                nextgen
            ));
        }
        assert!(!node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f/status",
            nextgen
        ));
        assert!(!node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f",
            nextgen
        ));
        assert!(node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f/synced",
            nextgen
        ));
        assert!(node_protected(
            &Method::DELETE,
            "/api/v1/changefeeds/f",
            nextgen
        ));
    }

    #[test]
    fn persisted_topology_uses_only_the_exact_numeric_scope() {
        let now = 100_000_000_000_u128;
        let rows = [
            ("/keyspaces/tidb/1/topology/tidb/", "scope:4000"),
            ("/keyspaces/tidb/12/topology/tidb/", "namesake:4001"),
            ("/keyspaces/tidb/0/topology/tidb/", "zero:4002"),
            ("/topology/tidb/", "classic:4003"),
        ]
        .into_iter()
        .flat_map(|(prefix, address)| {
            [("info", "{}".to_owned()), ("ttl", now.to_string())].map(move |(kind, value)| {
                KeyValue {
                    key: format!("{prefix}{address}/{kind}").into_bytes(),
                    value: value.into_bytes(),
                    ..Default::default()
                }
            })
        })
        .collect::<Vec<_>>();
        assert_eq!(
            topology_at(&rows, now, "/keyspaces/tidb/1/topology/tidb/"),
            vec![("scope".into(), 4000)]
        );
        assert_eq!(
            topology_at(&rows, now, "/keyspaces/tidb/0/topology/tidb/"),
            vec![("zero".into(), 4002)]
        );
        assert!(topology_at(&rows, now, "/keyspaces/tidb/16777214/topology/tidb/").is_empty());
    }

    #[test]
    fn topology_requires_live_ttl_and_preserves_tcp_addresses() {
        let now = 100_000_000_000_u128;
        let kv = |key: &str, value: &str| KeyValue {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
            ..Default::default()
        };
        let rows = vec![
            kv("/topology/tidb/127.0.0.1:4000/info", "{}"),
            kv("/topology/tidb/127.0.0.1:4000/ttl", "55000000000"),
            kv("/topology/tidb/HOST:80/info", "{}"),
            kv("/topology/tidb/HOST:80/ttl", "110000000000"),
            kv("/topology/tidb/[::1]:4001/info", "{}"),
            kv("/topology/tidb/[::1]:4001/ttl", "100000000000"),
            kv("/topology/tidb/stale:4002/info", "{}"),
            kv("/topology/tidb/stale:4002/ttl", "54999999999"),
            kv("/topology/tidb/missing:4003/info", "{}"),
            kv("/topology/tidb/ghost:4004/ttl", "100000000000"),
            kv("/topology/tidb/bad:70000/info", "{}"),
            kv("/topology/tidb/bad:70000/ttl", "100000000000"),
            kv("/topology/tidb/invalid:4005/info", "{}"),
            kv("/topology/tidb/invalid:4005/ttl", "not-a-time"),
            kv("/other/127.0.0.1:4006/info", "{}"),
            kv("/other/127.0.0.1:4006/ttl", "100000000000"),
        ];
        assert_eq!(
            topology(&rows, now),
            vec![
                ("127.0.0.1".into(), 4000),
                ("HOST".into(), 80),
                ("::1".into(), 4001)
            ]
        );
    }
