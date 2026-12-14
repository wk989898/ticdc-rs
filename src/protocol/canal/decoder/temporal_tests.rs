use super::*;

#[test]
fn declared_precision_values_metadata_and_rejections_match_native_consumer() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-temporal-declared-native.json"
    ))
    .unwrap();
    let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let label = case["input"]["label"].as_str().unwrap();
        let mut decoder = Decoder::new(true, Compression::None, 1 << 20).unwrap();
        let input = wire::tests::bytes(case["input"]["actions"][0]["hex"].as_str().unwrap());
        decoder.add_key_value(&[], &input).unwrap();
        assert_eq!(
            decoder.has_next().unwrap(),
            Some(MessageType::Row),
            "{label}"
        );
        let message = decoder.next_dml_message().unwrap();
        let expected = &case["native"]["trace"][3];
        let event = message.materialize();
        assert_eq!(
            event.is_ok(),
            expected["ok"].as_bool().unwrap(),
            "{label}: {:?}",
            event.as_ref().err()
        );
        if let Ok(event) = event {
            let event = json_tests::event(&event);
            assert_eq!(event, expected["data"], "{label}");
            accepted += 1;
            fields += event["rows"][0]["after"].as_array().unwrap().len();
        } else {
            rejected += 1;
        }
    }
    assert_eq!((accepted, rejected, fields), (700, 609, 700));
    println!("CANAL_NATIVE_DECLARED_TEMPORAL 1309 cases;700 accepted;609 rejected;700 fields;all metadata and values compared");
}
