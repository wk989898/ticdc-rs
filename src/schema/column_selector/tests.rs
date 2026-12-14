    use super::*;
    use crate::large_message::{Compression, Spec as Large};

    #[test]
    fn pinned_go_selection_validation_and_both_codecs() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 576);
        for (serial, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let table = Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "MiX",
                "Items",
                true,
            )
            .unwrap();
            let replica = json!({"case_sensitive":case["sensitive"],"sink":{"case_sensitive":case["sensitive"],"column_selectors":case["selectors"],"dispatchers":case["dispatchers"]}});
            // Native update verification receives catalog fingerprints rather
            // than raw TableInfo. Exact matcher rules must survive that boundary.
            let stored: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let mut validation_replica = replica.clone();
            for name in ["column_selectors", "dispatchers"] {
                if validation_replica["sink"][name].is_null() {
                    validation_replica["sink"][name] = json!([]);
                }
            }
            let validated = crate::table_verifier::verify(
                &serde_json::from_value(validation_replica).unwrap(),
                "kafka",
                "events",
                case["protocol"].as_str().unwrap(),
                &[crate::table_verifier::Table {
                    schema: &table.db,
                    info: &stored,
                    eligible: true,
                }],
            );
            assert_eq!(
                validated.is_err(),
                case["verify_error"] == true,
                "catalog verification {serial}: {validated:?}"
            );
            let spec = Spec::from_replica(&replica).unwrap();
            let router = crate::mq_route::Spec::from_replica(&replica).unwrap();
            let compiled = spec.as_ref().map(|s| s.compile(router.as_ref()).unwrap());
            let selected = compiled.as_ref().and_then(|s| s.get(&table));
            let columns = table
                .columns
                .iter()
                .filter(|c| selected.is_none_or(|s| s.matches(&c.name)))
                .map(|c| c.name.clone())
                .collect::<Vec<_>>();
            assert_eq!(json!(columns), case["selected"], "selected {serial}");
            let verified = compiled
                .as_ref()
                .map(|s| s.verify(&table, "events", case["protocol"].as_str().unwrap()))
                .unwrap_or(Ok(()));
            assert_eq!(
                verified.is_err(),
                case["verify_error"] == true,
                "verify {serial}: {verified:?}"
            );
            let after = case["after"].as_array().map(Vec::as_slice);
            let before = case["before"].as_array().map(Vec::as_slice);
            let actual = if case["protocol"] == "canal-json" {
                crate::canal::row_selected(
                    &table,
                    470232271403876354,
                    after,
                    before,
                    &crate::canal::Config {
                        enable_tidb_extension: true,
                        ..Default::default()
                    },
                    100000,
                    selected,
                )
                .map(|m| {
                    let mut v: Value = serde_json::from_slice(&m.value).unwrap();
                    v["ts"] = json!(0);
                    v
                })
            } else {
                crate::open::Frame::row(&table, 470232271403876354, None, after, before, selected)
                    .map(|m| {
                        assert_eq!(
                            serde_json::from_slice::<Value>(&m.key).unwrap(),
                            case["key"],
                            "key {serial}"
                        );
                        serde_json::from_slice::<Value>(&m.value).unwrap()
                    })
            };
            assert_eq!(
                actual.is_err(),
                case["encode_error"] == true,
                "encode {serial}: {actual:?}"
            );
            if let Ok(value) = actual {
                assert_eq!(value, case["expected"], "message {serial}")
            }
        }
    }

    #[tokio::test]
    async fn native_config_binding_and_default_selector_case_are_preserved() {
        let uri = "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let prepared=crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"case_sensitive":true,"sink":{"column_selectors":[{"matcher":["test.*"],"columns":["id"]}]}}}),|_|async{Ok(())}).await.unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &prepared.replica).unwrap()
        else {
            panic!("wrong sink")
        };
        assert!(!spec.column_selectors.as_ref().unwrap().case_sensitive);
        assert_eq!(
            spec.column_selectors.as_ref().unwrap().rules[0].columns,
            ["id"]
        );
        let persisted = serde_json::to_value(&spec).unwrap();
        assert_eq!(
            serde_json::from_value::<crate::kafka::Spec>(persisted).unwrap(),
            spec
        );
        let legacy = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(&legacy)
            .unwrap()
            .get("column_selectors")
            .is_none());
    }

    #[test]
    fn unselected_large_values_do_not_trigger_external_claim_publication() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&fixture["tables"]["pk"], "MiX", "Items", true).unwrap();
        let selector = ColumnFilter::compile(&["id".into()]).unwrap();
        let config = crate::canal::Config {
            enable_tidb_extension: true,
            large_message: Some(Large {
                compression: Compression::None,
                handle_key_only: false,
                claim_check: Some(crate::claim_check::Spec {
                    storage_uri: "noop:///".into(),
                    raw_value: false,
                }),
            }),
            ..Default::default()
        };
        let value = crate::canal::row_selected(
            &table,
            100,
            Some(&[json!(1), json!("x".repeat(10000)), json!(7)]),
            None,
            &config,
            1000,
            Some(&selector),
        )
        .unwrap();
        assert!(value.claim.is_none());
        let decoded: Value = serde_json::from_slice(&value.value).unwrap();
        assert_eq!(decoded["data"], json!([{"ID":"1"}]));
        assert_eq!(decoded["mysqlType"].as_object().unwrap().len(), 1);
    }
