    use super::*;

    #[test]
    fn native_v858_table_validation_outcomes() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json")).unwrap();
        let native: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/verify-table-native.json"))
                .unwrap();
        let schema = fixture["schema"].as_str().unwrap();
        let mut checked = 0;
        for case in native.as_array().unwrap() {
            let request = &case["request"];
            let config: Config = serde_json::from_value(request["replica_config"].clone()).unwrap();
            let catalog: crate::preflight::Request =
                serde_json::from_value(request.clone()).unwrap();
            let filter = catalog.filter().unwrap();
            let tables: Vec<_> = array(&fixture["tables"])
                .iter()
                .filter(|t| {
                    filter.matches_schema(schema)
                        && filter.matches_rule(schema, original(&t["name"]))
                        && t["sequence"].is_null()
                })
                .map(|info| Table {
                    schema,
                    info,
                    eligible: crate::preflight::eligible(info),
                })
                .collect();
            let uri = reqwest::Url::parse(request["sink_uri"].as_str().unwrap()).unwrap();
            let protocol = uri
                .query_pairs()
                .find(|(key, _)| key == "protocol")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_else(|| {
                    request["replica_config"]["sink"]["protocol"]
                        .as_str()
                        .unwrap_or_default()
                        .into()
                });
            let result = verify(
                &config,
                uri.scheme(),
                uri.path().trim_matches('/'),
                &protocol,
                &tables,
            );
            let stage = result.as_ref().map(|_| "valid").unwrap_or_else(|e| e.stage);
            assert_eq!(
                stage,
                case["stage"].as_str().unwrap(),
                "{}: {:?}",
                case["name"],
                result
            );
            if let Err(error) = result {
                assert!(
                    case["error"]
                        .as_str()
                        .unwrap()
                        .contains(&format!("[CDC:{}]", error.code)),
                    "{}: {}",
                    case["name"],
                    error
                );
            }
            checked += 1;
        }
        assert_eq!(checked, 266);
        println!("matched {checked} independently generated native table outcomes");
    }
