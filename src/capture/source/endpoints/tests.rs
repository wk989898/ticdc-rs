    use super::*;

    #[test]
    fn pd_endpoint_lists_validate_every_member_and_preserve_order() {
        assert_eq!(
            parse("http://a:2379,http://b:2379,http://a:2379", false).unwrap(),
            ["http://a:2379/", "http://b:2379/"]
        );
        for invalid in [
            "",
            "http://a:2379,",
            "http://a:2379,https://b:2379",
            "http://a:2379,not-a-url",
        ] {
            assert!(parse(invalid, false).is_err(), "{invalid}");
        }
        assert!(parse("https://a:2379,https://b:2379", true).is_ok());
        assert!(parse("http://a:2379", true).is_err());
    }

    #[test]
    fn discovery_rejects_foreign_clusters_before_learning_their_endpoints() {
        let connections = Connections::unconnected_test(42, "http://seed:2379/");
        let response = |cluster_id| pdpb::GetMembersResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id,
                ..Default::default()
            }),
            members: vec![pdpb::Member {
                client_urls: vec![
                    "http://member:2379".into(),
                    "https://different-policy:2379".into(),
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(connections.learn(response(43)).is_err());
        assert_eq!(connections.candidates(), ["http://seed:2379/"]);
        connections.learn(response(42)).unwrap();
        connections.learn(response(42)).unwrap();
        assert_eq!(
            connections.candidates(),
            ["http://seed:2379/", "http://member:2379/"]
        );
    }
