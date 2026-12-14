use super::*;

fn spec(expression: &str) -> Spec {
    Spec {
        case_sensitive: true,
        rules: vec![Rule {
            matcher: vec!["*.*".into()],
            topic: expression.into(),
            partition: "default".into(),
            index: String::new(),
            columns: Vec::new(),
        }],
    }
}

#[test]
fn pinned_go_static_topic_dispatcher() {
    let router = spec("cdctest").compile(false).unwrap();
    assert_eq!(router.topic("db1", "tbl1", "events").unwrap(), "cdctest");
}

#[test]
fn pinned_go_dynamic_topic_for_schema() {
    let router = spec("hello_{schema}_world").compile(false).unwrap();
    for (schema, table, expected) in [
        ("test1", "tb1", "hello_test1_world"),
        ("test1", "tb2", "hello_test1_world"),
        ("test2", "tb1", "hello_test2_world"),
        ("test2", "tb2", "hello_test2_world"),
    ] {
        assert_eq!(router.topic(schema, table, "events").unwrap(), expected);
    }
}

#[test]
fn pinned_go_dynamic_topic_for_table() {
    let router = spec("{schema}_{table}").compile(false).unwrap();
    for (schema, table, expected) in [
        ("test1", "tb1", "test1_tb1"),
        ("test1", "tb2", "test1_tb2"),
        ("test2", "tb1", "test2_tb1"),
        ("test2", "tb2", "test2_tb2"),
    ] {
        assert_eq!(router.topic(schema, table, "events").unwrap(), expected);
    }
}

#[test]
fn pinned_go_schema_optional() {
    let router = spec("prefix_{table}").compile(false).unwrap();
    assert_eq!(
        router.topic("test", "table1", "events").unwrap(),
        "prefix_table1"
    );
}

#[test]
fn pinned_go_table_optional() {
    let router = spec("prefix_{schema}").compile(false).unwrap();
    assert_eq!(
        router.topic("test", "abc", "events").unwrap(),
        "prefix_test"
    );
}

#[test]
fn pinned_go_invalid_expression_class_and_context() {
    let invalid = "%invalid{schema}";
    for avro in [false, true] {
        let error = spec(invalid).compile_for_codec(false, avro).err().unwrap();
        let typed = error.downcast_ref::<TopicExpressionError>().unwrap();
        assert_eq!(typed.code(), "CDC:ErrKafkaInvalidConfig");
        assert!(error.to_string().contains(invalid));
        if avro {
            assert!(error.to_string().contains("Avro"));
        }
    }
}

#[test]
fn pinned_go_substitution_table() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/pinned-topic-dispatch.json"
    ))
    .unwrap();
    for case in fixture["original_substitution_cases"].as_array().unwrap() {
        let expression = case["expression"].as_str().unwrap();
        let router = spec(expression).compile(false);
        let wanted_error = case["wantErr"].as_str().unwrap_or_default();
        if !wanted_error.is_empty() {
            let error = router.err().unwrap();
            assert!(error.downcast_ref::<TopicExpressionError>().is_some());
            assert!(error.to_string().contains(wanted_error), "{case}: {error}");
        } else {
            assert_eq!(
                router
                    .unwrap()
                    .topic(
                        case["schema"].as_str().unwrap_or_default(),
                        case["table"].as_str().unwrap_or_default(),
                        "events"
                    )
                    .unwrap(),
                case["expected"].as_str().unwrap(),
                "{case}"
            );
        }
    }
}

#[test]
fn pinned_go_avro_codec_entry_validation() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/pinned-topic-dispatch.json"
    ))
    .unwrap();
    assert_eq!(fixture["codec_cases"].as_array().unwrap().len(), 26);
    for case in fixture["codec_cases"].as_array().unwrap() {
        let expression = case["expression"].as_str().unwrap();
        let avro = case["avro"].as_bool().unwrap();
        let mut sink = crate::kafka::Spec::parse(
            if avro {
                "kafka://127.0.0.1:9092/events?protocol=avro&schema-registry=http://127.0.0.1:8081"
            } else {
                "kafka://127.0.0.1:9092/events?protocol=open-protocol"
            },
            Vec::new(),
        )
        .unwrap();
        sink.native_router = Some(spec(expression));
        let result = sink.validate();
        if case["error"] == true {
            assert_eq!(case["kafka_invalid_config"], true);
            let error = result.err().unwrap();
            assert_eq!(
                error.downcast_ref::<TopicExpressionError>().unwrap().code(),
                "CDC:ErrKafkaInvalidConfig",
                "{case}"
            );
            assert!(error.to_string().contains(expression), "{case}");
            if avro {
                assert!(error.to_string().contains("Avro"), "{case}");
            }
        } else {
            result.unwrap();
            assert_eq!(
                spec(expression)
                    .compile_for_codec(false, avro)
                    .unwrap()
                    .topic("Mixed", "Orders", "events")
                    .unwrap(),
                case["topic"],
                "{case}"
            );
        }
    }
}

#[test]
fn pinned_go_pulsar_expression_rfc_and_substitution() {
    let fixture: Value = serde_json::from_str(r#"{"original_pulsar_cases":[{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public_test-table","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public/_test-table","name":"like a full topic ,need '/' after 'test-table'","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of a <topic> and topic name must contain '{schema}'and simple topic name must not contain '/')","original":{"expression":"persistent_public/test__{table}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}_{table}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}/{table}/test/name","name":"like a full topic, but more '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://test/{table}/test/name/admin","name":"like a full topic, but more '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"non-persistent://public/test_{schema}_{table}","name":"like a full topic, but less '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"non-persistent://public/test {table}_123456aaaa","name":"like a full topic, but less '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":false,"original":{"expectedTopic":"public","expression":"public","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"public"},{"error":false,"original":{"expectedTopic":"_xyz","expression":"_xyz","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"_xyz"},{"error":false,"original":{"expectedTopic":"123456","expression":"123456","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"123456"},{"error":false,"original":{"expectedTopic":"ABCD","expression":"ABCD","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"ABCD"},{"error":false,"original":{"expectedTopic":"persistent:public_test-table","expression":"persistent:public_test-table","name":"like a full topic ,no {schema}"},"schema":"schema","table":"table","topic":"persistent:public_test-table"},{"error":false,"original":{"expectedTopic":"schema","expression":"{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"schema"},{"error":false,"original":{"expectedTopic":"AZ_schema","expression":"AZ_{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"AZ_schema"},{"error":false,"original":{"expectedTopic":"table_schema","expression":"{table}_{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"table_schema"},{"error":false,"original":{"expectedTopic":"123_schema_non-persistenttest__table)","expression":"123_{schema}_non-persistenttest__{table})","name":"simple topic"},"schema":"schema","table":"table","topic":"123_schema_non-persistenttest__table)"},{"error":false,"original":{"expectedTopic":"persistent_public_test_schema_table","expression":"persistent_public_test_{schema}_{table}","name":"simple topic"},"schema":"schema","table":"table","topic":"persistent_public_test_schema_table"},{"error":false,"original":{"expectedTopic":"persistentschema_table","expression":"persistent{schema}_{table}","name":"simple topic"},"schema":"schema","table":"table","topic":"persistentschema_table"},{"error":false,"original":{"expectedTopic":"persistent://public/default/schema_table","expression":"persistent://public/default/{schema}_{table}","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://public/default/schema_table"},{"error":false,"original":{"expectedTopic":"persistent://public/default/2342-schema_abc234","expression":"persistent://public/default/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://public/default/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"persistent://schema/schema/2342-schema_abc234","expression":"persistent://{schema}/{schema}/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://schema/schema/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"persistent://schema/dev/2342-schema_abc234","expression":"persistent://{schema}/dev/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://schema/dev/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"non-persistent://public/default/test_schema_table_back_up","expression":"non-persistent://public/default/test_{schema}_{table}_back_up","name":"full topic"},"schema":"schema","table":"table","topic":"non-persistent://public/default/test_schema_table_back_up"},{"error":false,"original":{"expectedTopic":"123_schema_non-persistenttest__table","expression":"123_{schema}_non-persistenttest__{table}","name":"full topic"},"schema":"schema","table":"table","topic":"123_schema_non-persistenttest__table"}]}"#).unwrap();
    let cases = fixture["original_pulsar_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 28);
    for case in cases {
        let expression = case["original"]["expression"].as_str().unwrap();
        let result = spec(expression).compile(true);
        if case["error"] == true {
            let error = result.err().unwrap();
            let typed = error.downcast_ref::<TopicExpressionError>().unwrap();
            assert_eq!(typed.code(), case["rfc_code"].as_str().unwrap(), "{case}");
            assert!(
                error
                    .to_string()
                    .contains(case["original"]["wantErr"].as_str().unwrap()),
                "{case}: {error}"
            );
        } else {
            let actual = result
                .unwrap()
                .topic(
                    case["schema"].as_str().unwrap(),
                    case["table"].as_str().unwrap(),
                    "events",
                )
                .unwrap();
            assert_eq!(actual, case["topic"], "{case}");
            assert_eq!(actual, case["original"]["expectedTopic"], "{case}");
        }
    }
}
