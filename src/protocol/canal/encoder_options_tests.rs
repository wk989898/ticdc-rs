use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/canal-encoder-options-native.json"
    ))
    .unwrap()
}

fn without_wall_clock(mut packet: Value) -> Value {
    assert!(packet["ts"].as_u64().unwrap() > 0);
    packet.as_object_mut().unwrap().remove("ts");
    packet
}

#[test]
fn row_key_and_delete_projection_match_actual_native_encoder() {
    let fixture = fixture();
    let inputs = fixture["catalog"]["rows"].as_array().unwrap();
    let expected = fixture["observations"]["rows"].as_array().unwrap();
    assert_eq!((inputs.len(), expected.len()), (85, 85));
    let mut accepted = 0;
    let mut rejected = 0;
    for (input, reference) in inputs.iter().zip(expected) {
        assert_eq!(input["label"], reference["label"]);
        let table = Table::from_value_mode(
            &input["table_info"],
            input["schema"].as_str().unwrap(),
            input["table_info"]["name"]["O"].as_str().unwrap(),
            input["allow_ineligible"] == true,
        )
        .unwrap();
        let values = |name: &str| input[name].as_array().map(Vec::as_slice);
        let selector = input["selected"].as_array().map(|names| {
            crate::filter::ColumnFilter::compile(
                &names
                    .iter()
                    .map(|n| n.as_str().unwrap().to_owned())
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        });
        let key = input["row_key"]
            .as_str()
            .map(|s| STANDARD.decode(s).unwrap());
        let config = Config {
            enable_tidb_extension: input["extension"] == true,
            output_row_key: input["output_row_key"] == true,
            delete_only_handle_key_columns: input["delete_only_handle_key_columns"] == true,
            content_compatible: input["content_compatible"] == true,
            only_output_updated_columns: input["only_output_updated_columns"] == true,
            ..Default::default()
        };
        let result = row_selected_with_key(
            &table,
            input["commit_ts"].as_u64().unwrap(),
            values("after"),
            values("before"),
            &config,
            10 << 20,
            selector.as_ref(),
            key.as_deref(),
        );
        assert_eq!(
            result.is_ok(),
            reference["accepted"] == true,
            "{}: {:?}",
            input["label"],
            result.as_ref().err()
        );
        if let Ok(message) = result {
            let packet: Value = serde_json::from_slice(&message.value).unwrap();
            assert_eq!(
                without_wall_clock(packet),
                without_wall_clock(reference["packet"].clone()),
                "{}",
                input["label"]
            );
            accepted += 1;
        } else {
            assert!(reference["error"]
                .as_str()
                .unwrap()
                .contains("not found valid columns"));
            rejected += 1;
        }
    }
    assert_eq!((accepted, rejected), (82, 3));
    println!("CANAL_NATIVE_ENCODER_OPTIONS 85 rows;82 accepted;3 rejected;all fields except wall-clock ts compared");
}

#[test]
fn original_rowkey_reaches_the_encoder_from_a_wire_row() {
    let fixture = fixture();
    let input = &fixture["original_wire_input"];
    let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
    let event = crate::cdcpb::event::Row {
        key: STANDARD.decode(input["row_key"].as_str().unwrap()).unwrap(),
        value: STANDARD
            .decode(input["after"]["row_v2"].as_str().unwrap())
            .unwrap(),
        op_type: 1,
        commit_ts: input["commit_ts"].as_u64().unwrap(),
        ..Default::default()
    };
    let config = Config {
        enable_tidb_extension: true,
        output_row_key: true,
        content_compatible: true,
        only_output_updated_columns: true,
        ..Default::default()
    };
    let message = event_selected(&table, &event, &config, 10 << 20, None)
        .unwrap()
        .unwrap();
    let actual: Value = serde_json::from_slice(&message.value).unwrap();
    assert_eq!(
        without_wall_clock(actual),
        without_wall_clock(fixture["original_packet"].clone())
    );
}

#[test]
fn native_output_row_key_binding_and_mq_replica_projection() {
    let fixture = fixture();
    let inputs = fixture["catalog"]["configs"].as_array().unwrap();
    let expected = fixture["observations"]["configs"].as_array().unwrap();
    assert_eq!((inputs.len(), expected.len()), (41, 41));
    for (input, reference) in inputs.iter().zip(expected) {
        assert_eq!(input["label"], reference["label"]);
        let uri = input["uri"].as_str().unwrap();
        let mut replica = input["replica"].clone();
        let mut result = if crate::storage::is_storage(uri) {
            // This exercises Config.Apply's codec boundary. ChangeFeedInfo
            // later clears MQ-only file fields for an admitted storage feed.
            crate::storage::Spec::native(uri, &replica).map(|s| s.canal)
        } else {
            crate::mq::Spec::native(uri, &replica).map(|s| match s {
                crate::mq::Spec::Kafka(s) => s.canal.unwrap(),
                crate::mq::Spec::Pulsar(s) => s.canal,
                _ => unreachable!(),
            })
        };
        if !input["embedded_force_replicate"].is_null() {
            replica["sink"]["force_replicate"] = input["embedded_force_replicate"].clone();
        }
        if let Ok(config) = &mut result {
            if let Err(error) = config.apply_replica(&replica) {
                result = Err(error);
            }
        }
        assert_eq!(
            result.is_ok(),
            reference["accepted"] == true,
            "{}: {result:?}",
            input["label"]
        );
        match result {
            Ok(config) => {
                let actual = json!({
                    "enable_tidb_extension":config.enable_tidb_extension,
                    "output_row_key":config.output_row_key,
                    "delete_only_handle_key_columns":config.delete_only_handle_key_columns,
                    "only_output_updated_columns":config.only_output_updated_columns,
                    "content_compatible":config.content_compatible,
                });
                assert_eq!(actual, reference["config"], "{}", input["label"]);
            }
            Err(error) => assert_eq!(
                error.to_string(),
                reference["error"].as_str().unwrap(),
                "{}",
                input["label"]
            ),
        }
    }
    println!("CANAL_NATIVE_ENCODER_OPTIONS_CONFIG 41 actual native v2 API to Config.Apply cases compared");
}

#[test]
fn old_bindings_keep_their_bytes_and_enabled_options_round_trip() {
    let old = r#"{"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false}"#;
    let config: Config = serde_json::from_str(old).unwrap();
    assert_eq!(serde_json::to_string(&config).unwrap(), old);
    for (row_key, delete) in [(true, false), (false, true), (true, true)] {
        let config = Config {
            output_row_key: row_key,
            delete_only_handle_key_columns: delete,
            ..Default::default()
        };
        let encoded = serde_json::to_value(&config).unwrap();
        assert_eq!(encoded.get("output_row_key").is_some(), row_key);
        assert_eq!(
            encoded.get("delete_only_handle_key_columns").is_some(),
            delete
        );
        assert_eq!(serde_json::from_value::<Config>(encoded).unwrap(), config);
    }
}

#[test]
fn rowkey_query_bytes_and_duplicates_match_native_across_sink_schemes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/canal-output-row-key-native-URI.json"
    ))
    .unwrap();
    let inputs = fixture["catalog"]["configs"].as_array().unwrap();
    let observations = fixture["observations"]["configs"].as_array().unwrap();
    assert_eq!((inputs.len(), observations.len()), (120, 120));
    for (input, reference) in inputs.iter().zip(observations) {
        assert_eq!(input["label"], reference["label"]);
        let uri = input["uri"].as_str().unwrap();
        let mut results = vec![crate::mq::Spec::native(uri, &input["replica"])];
        if !uri.starts_with("pulsar+http:") {
            results.push(crate::mq::Spec::parse(uri, vec![]));
        }
        for result in results {
            assert_eq!(
                result.is_ok(),
                reference["accepted"] == true,
                "{}: {:?}",
                input["label"],
                result.as_ref().err()
            );
            match result {
                Ok(spec) => {
                    let config = match spec {
                        crate::mq::Spec::Kafka(s) => s.canal.unwrap(),
                        crate::mq::Spec::Pulsar(s) => s.canal,
                        crate::mq::Spec::Storage(s) => s.canal,
                        _ => unreachable!(),
                    };
                    assert_eq!(
                        config.output_row_key,
                        reference["config"]["output_row_key"] == true,
                        "{}",
                        input["label"]
                    );
                }
                Err(error) => assert_eq!(
                    error.to_string(),
                    reference["error"].as_str().unwrap(),
                    "{}",
                    input["label"]
                ),
            }
        }
    }
    println!("CANAL_NATIVE_ROWKEY_URI 120 cases;5 schemes;native and supported legacy entrypoints compared");
}

#[tokio::test]
async fn native_runtime_guard_accepts_canal_delete_projection() {
    for uri in [
        "kafka://host/events?protocol=canal-json",
        "pulsar://host/events?protocol=canal-json",
    ] {
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"sink":{"delete_only_output_handle_key_columns":true}}}),
            |_| async {Ok(())},
        ).await.unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
    }
}
