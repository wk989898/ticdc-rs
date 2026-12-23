use super::*;

fn table() -> Table {
    let original: Value = include_str!("../../../tests/fixtures/original-open-native-types-go.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|r| r["root"] == "TestIntegerTypes")
        .unwrap();
    let mut schema = original["rows"][0]["table_info"].clone();
    schema["cols"].as_array_mut().unwrap().truncate(3);
    Table::from_value(&schema, "test", "t").unwrap()
}
fn row(after: Option<&[Value]>, before: Option<&[Value]>) -> Frame {
    Frame::row(&table(), 42, Some(99), after, before, None).unwrap()
}
fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.value).unwrap()
}

#[test]
fn updated_old_columns_preserve_null_transitions_and_complete_after_image() {
    let before = [json!(1), Value::Null, json!(2)];
    let after = [json!(1), json!(5), Value::Null];
    let config = Config {
        only_output_updated_columns: true,
        ..Default::default()
    };
    let original = row(Some(&after), Some(&before));
    let key = original.key.clone();
    let projected = original.configured(&config).unwrap();
    assert_eq!(projected.key, key);
    let value = body(&projected);
    assert_eq!(value["u"].as_object().unwrap().len(), 3);
    assert_eq!(value["p"].as_object().unwrap().len(), 2);
    assert!(value["p"].get("id").is_none());
    assert_eq!(value["p"]["a"]["v"], Value::Null);
    assert_eq!(value["p"]["b"]["v"], 2);
    let [packet]: [_; 1] = packets(vec![projected], 1024, 16)
        .unwrap()
        .try_into()
        .unwrap_or_else(|_| panic!("one packet"));
    let mut decoder = decoder::Decoder::new(Compression::None, 1024 * 1024).unwrap();
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
    let decoder::Event::Row(decoded) = decoder.next_event().unwrap() else {
        panic!("row")
    };
    let old = decoded.before.unwrap();
    assert_eq!(old.len(), 3);
    assert_eq!(
        old.iter().find(|c| c.name == "id").unwrap().value,
        decoder::Scalar::Signed(1)
    );
    assert_eq!(
        old.iter().find(|c| c.name == "a").unwrap().value,
        decoder::Scalar::Null
    );
    assert_eq!(
        old.iter().find(|c| c.name == "b").unwrap().value,
        decoder::Scalar::Unsigned(2)
    );
}

#[test]
fn updated_columns_match_by_name_and_keep_preimage_order() {
    let config = Config {
        only_output_updated_columns: true,
        ..Default::default()
    };
    let after = [json!(1), json!(2), json!(3)];
    let before = [json!(9), json!(2), json!(1)];
    for sparse in [false, true] {
        let mut frame = row(Some(&after), Some(&before));
        let mut value: RowValue = serde_json::from_slice(&frame.value).unwrap();
        let old = &mut value.p.as_mut().unwrap().0;
        old.reverse();
        if sparse {
            old.retain(|(name, _)| name != "a");
        }
        frame.value = serde_json::to_vec(&value).unwrap();

        let projected = frame.configured(&config).unwrap();
        let value: RowValue = serde_json::from_slice(&projected.value).unwrap();
        let old = value.p.unwrap().0;
        assert_eq!(old.len(), 2);
        assert_eq!(old[0].0, "b");
        assert_eq!(old[0].1.v, 1);
        assert_eq!(old[1].0, "id");
        assert_eq!(old[1].1.v, 9);
    }
}

#[test]
fn old_value_and_delete_projection_apply_to_their_own_row_kinds() {
    let before = [json!(1), json!(2), json!(3)];
    let after = [json!(1), json!(4), json!(3)];
    let config = Config {
        output_old_value: false,
        delete_only_handle_key_columns: true,
        ..Default::default()
    };
    let update = row(Some(&after), Some(&before))
        .configured(&config)
        .unwrap();
    assert!(body(&update).get("p").is_none());
    assert_eq!(body(&update)["u"].as_object().unwrap().len(), 3);
    let insert = row(Some(&after), None).configured(&config).unwrap();
    assert_eq!(body(&insert)["u"].as_object().unwrap().len(), 3);
    let delete = row(None, Some(&before)).configured(&config).unwrap();
    assert_eq!(body(&delete)["d"].as_object().unwrap().len(), 1);
    assert_eq!(body(&delete)["d"]["id"]["v"], 1);
    assert!(serde_json::from_slice::<Value>(&delete.key)
        .unwrap()
        .get("ohk")
        .is_none());
    let mut no_handle = table();
    no_handle.keys.clear();
    let invalid = Frame::row(&no_handle, 42, None, None, Some(&before), None)
        .unwrap()
        .configured(&config)
        .err()
        .unwrap();
    assert!(invalid.is::<InvalidData>() && invalid.is::<crate::ddl::Fatal>());
    let large = Frame::row(&no_handle, 42, None, Some(&after), None, None)
        .unwrap()
        .handle_only(None)
        .err()
        .unwrap();
    assert!(large.is::<InvalidData>() && large.is::<crate::ddl::Fatal>());
}

#[test]
fn unchanged_old_image_remains_empty_and_handle_projection_accepts_it() {
    let after = [json!(1), json!(2), json!(3)];
    let config = Config {
        only_output_updated_columns: true,
        ..Default::default()
    };
    let frame = row(Some(&after), Some(&after)).configured(&config).unwrap();
    assert_eq!(body(&frame)["p"], json!({}));
    let projected = frame.handle_only(None).unwrap();
    assert_eq!(body(&projected)["p"], json!({}));
    assert_eq!(body(&projected)["u"].as_object().unwrap().len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&projected.key).unwrap()["ohk"],
        true
    );
}

#[test]
fn native_binding_preserves_first_query_value_file_merge_and_legacy_serialization() {
    let uri = "kafka://broker/events?protocol=open-protocol";
    let legacy = crate::kafka::Spec::parse(uri, vec![]).unwrap();
    let encoded = serde_json::to_value(&legacy).unwrap();
    assert!(encoded.get("open").is_none());
    assert_eq!(
        serde_json::from_value::<crate::kafka::Spec>(encoded).unwrap(),
        legacy
    );
    for value in ["1", "t", "T", "TRUE", "true", "True"] {
        let parsed = crate::kafka::Spec::parse(
            &format!("{uri}&only-output-updated-columns={value}&only-output-updated-columns=false"),
            vec![],
        )
        .unwrap();
        assert!(parsed.open.only_output_updated_columns);
    }
    let replica = json!({"sink":{"open":{"output_old_value":false},"only_output_updated_columns":true,"delete_only_output_handle_key_columns":true}});
    let crate::mq::Spec::Kafka(bound) = crate::mq::Spec::native(
        &format!("{uri}&only-output-updated-columns=false"),
        &replica,
    )
    .unwrap() else {
        panic!("Kafka")
    };
    assert_eq!(
        bound.open,
        Config {
            output_old_value: false,
            only_output_updated_columns: true,
            delete_only_handle_key_columns: true
        }
    );
    let mut forbidden = replica.clone();
    forbidden["force_replicate"] = json!(true);
    assert!(crate::mq::Spec::native(uri, &forbidden)
        .unwrap_err()
        .to_string()
        .contains("ErrCodecInvalidConfig"));
    assert!(
        !Config::configured(uri, Some(&json!({"sink":{"open":{}}})))
            .unwrap()
            .output_old_value
    );
    assert!(
        Config::configured(&format!("{uri}&only-output-updated-columns=invalid"), None).is_err()
    );
}

#[test]
fn old_value_projection_precedes_message_sizing_and_compression() {
    let mut table = table();
    table.columns[1].tp = 15;
    table.columns[1].flag = 0;
    let after = [json!(1), json!("new"), json!(3)];
    let before = [json!(1), json!("old".repeat(10_000)), json!(3)];
    let original = Frame::row(&table, 42, None, Some(&after), Some(&before), None).unwrap();
    assert!(original.prepare(None, 512).err().unwrap().is::<TooLarge>());
    let config = Config {
        output_old_value: false,
        ..Default::default()
    };
    let projected = Frame::row(&table, 42, None, Some(&after), Some(&before), None)
        .unwrap()
        .configured(&config)
        .unwrap();
    assert!(projected.length() < 512);
    let spec = Spec {
        compression: Compression::Snappy,
        handle_key_only: false,
        claim_check: None,
    };
    let projected = projected
        .prepare(Some(&spec), 512)
        .unwrap()
        .finish(512)
        .unwrap();
    let [packet]: [_; 1] = packets(vec![projected], 512, 16)
        .unwrap()
        .try_into()
        .unwrap_or_else(|_| panic!("one packet"));
    let mut decoder = decoder::Decoder::new(Compression::Snappy, 1024 * 1024).unwrap();
    decoder.add_key_value(&packet.key, &packet.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
    let decoder::Event::Row(decoded) = decoder.next_event().unwrap() else {
        panic!("row")
    };
    assert!(decoded.before.is_none() && decoded.columns.len() == 3);
}
