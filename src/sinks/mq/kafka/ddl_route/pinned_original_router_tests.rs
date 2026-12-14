use super::*;
use crate::mq_route::pinned_original_router_tests::{fixture, items, new_router};

#[test]
fn original_ddl_headers_use_actual_kafka_routing_with_target_metadata() {
    let fixture = fixture();
    let mut router = None;
    let mut default = String::new();
    let mut count = 0;
    for record in fixture["records"].as_array().unwrap().iter().filter(|r| {
        r["root"] == "TestGetTopicForDDL"
            || r["root"] == "TestTableRoutingDoesNotAffectDDLTopicMatching"
    }) {
        if record["kind"] == "operation_NewEventRouter" {
            let (compiled, topic) = new_router(record);
            router = Some(compiled);
            default = topic;
        } else if record["kind"] == "operation_EventRouter.GetTopicForDDL" {
            let ddl = &items(record, "arguments")[1]["value"];
            let event = &ddl["event"];
            let source = (
                event["schema_name"].as_str().unwrap().into(),
                event["table_name"].as_str().unwrap().into(),
            );
            let previous = (
                event["extra_schema_name"].as_str().unwrap().into(),
                event["extra_table_name"].as_str().unwrap().into(),
            );
            let target = (
                ddl["target_schema"].as_str().unwrap().into(),
                ddl["target_table"].as_str().unwrap().into(),
            );
            let target_previous = (
                ddl["target_extra_schema"].as_str().unwrap().into(),
                ddl["target_extra_table"].as_str().unwrap().into(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &ddl["table_info"],
                previous_info: None,
                header: Some(&source),
                previous: Some(&previous),
                target_header: Some(&target),
                target_previous: Some(&target_previous),
            };
            assert_eq!(event["type"], 0); // preserve original omission, including routed rename
            let actual = native_topic(
                router.as_ref().unwrap(),
                &default,
                &target,
                event["type"].as_u64().unwrap(),
                event["query"].as_str().unwrap(),
                Some(metadata),
            )
            .unwrap();
            assert_eq!(
                actual,
                items(record, "returns")[0]["value"].as_str().unwrap()
            );
            count += 1;
        }
    }
    assert_eq!(count, 7);
}
