    use super::*;
    fn cases() -> Vec<Value> {
        serde_json::from_str(r####"[{"masked":"mysql://root:xxxxx@127.0.0.1:3306/?time-zone=Asia/Shanghai","original":true,"uri":"mysql://root:123456@127.0.0.1:3306/?time-zone=Asia/Shanghai"},{"masked":"kafka://127.0.0.1:9093/cdc?sasl-mechanism=SCRAM-SHA-256&sasl-password=xxxxx&sasl-user=ticdc","original":true,"uri":"kafka://127.0.0.1:9093/cdc?sasl-mechanism=SCRAM-SHA-256&sasl-user=ticdc&sasl-password=verysecure"},{"masked":"kafka://localhost/topic?a=first&sasl-password=xxxxx&z=last","original":false,"uri":"kafka://localhost/topic?z=last&sasl-password=secret&a=first"},{"masked":"kafka://localhost/topic?a=1&b=2&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?sasl-password=one&b=2&sasl-password=two&a=1"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&z=last","original":false,"uri":"kafka://localhost/topic?bad=%zz&sasl-password=secret&z=last"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&%FF=x","original":false,"uri":"kafka://localhost/topic?%FF=x&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=%FF","original":false,"uri":"kafka://localhost/topic?x=%FF&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=~%2A%21%27%28%29","original":false,"uri":"kafka://localhost/topic?x=~*%21%27%28%29&sasl-password=secret"},{"masked":"kafka://localhost/topic?b=two+words&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?sa%73l-password=secret&b=two%20words"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?%ZZ=bad&sasl-password=secret"},{"masked":"kafka://localhost/topic?a=one&a=two&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?a=one&a=two&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=1","original":false,"uri":"kafka://localhost/topic?sasl-password&x=1"},{"masked":"kafka://localhost/topic?SASL-PASSWORD=secret&b=two%20words","original":false,"uri":"kafka://localhost/topic?SASL-PASSWORD=secret&b=two%20words"},{"masked":"kafka://localhost/topic?sasl-password=one;discard=two&z=last","original":false,"uri":"kafka://localhost/topic?sasl-password=one;discard=two&z=last"}]"####).unwrap()
    }
    #[test]
    fn pinned_go_mask_sink_uri_exact_original_cases() {
        let cases = cases();
        let original: Vec<_> = cases
            .iter()
            .filter(|case| case["original"] == true)
            .collect();
        assert_eq!(original.len(), 2);
        for case in original {
            assert_eq!(
                mask(case["uri"].as_str().unwrap()),
                case["masked"].as_str().unwrap()
            );
        }
    }
    #[test]
    fn mask_sink_query_canonicalization_matches_pinned_go_witnesses() {
        let cases = cases();
        let witnesses: Vec<_> = cases
            .iter()
            .filter(|case| case["original"] == false)
            .collect();
        assert_eq!(witnesses.len(), 12);
        for case in witnesses {
            assert_eq!(
                mask(case["uri"].as_str().unwrap()),
                case["masked"].as_str().unwrap(),
                "{}",
                case["uri"]
            );
        }
    }
    #[test]
    fn native_feed_model_uses_canonical_mask_without_mutating_persisted_sink() {
        let cases = cases();
        assert_eq!(cases.len(), 14);
        for case in cases {
            let feed = Feed {
                ordered_transactions: false,
                sink_uri: case["uri"].as_str().unwrap().into(),
                downstream: None,
                replica: json!({}),
                created_at: "2026-11-23T00:00:00Z".into(),
                gid: Gid { low: 1, high: 2 },
                epoch: None,
                creator_version: None,
            };
            let before = serde_json::to_value(&feed).unwrap();
            let response = model(&feed, "mask-contract", 42, 1, &json!({"state":"stopped"}));
            assert_eq!(response["sink_uri"], case["masked"]);
            assert_eq!(serde_json::to_value(&feed).unwrap(), before);
        }
    }
