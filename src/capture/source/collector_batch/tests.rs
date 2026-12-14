    use super::*;
    use serde_json::json;

    #[test]
    fn redo_collector_count_is_enabled_separately_and_preserves_explicit_zero() {
        for count in [0, 1, 3, 8192] {
            let replica = json!({"event_collector_batch_count":7,"event_collector_batch_bytes":11,
                "consistent":{"level":"eventual","event_collector_batch_count":count}});
            let value = Spec::from_consistent(&replica).unwrap();
            assert_eq!(value, Some(count));
            let spec = Spec::redo(value).unwrap().unwrap();
            assert_eq!(
                spec.resolve(4096, 0),
                Limits::new(i64::from(count), 64 << 20)
            );
            assert_eq!(
                Spec::from_replica(&replica).unwrap().unwrap().count,
                Some(7)
            );
            assert_eq!(
                Spec::from_replica(&replica).unwrap().unwrap().bytes,
                Some(11)
            );
        }
        assert_eq!(Spec::redo(None).unwrap(), None);
        for count in [json!(-1), json!(8193), json!("3"), json!(1.5), json!(true)] {
            let mut replica =
                json!({"consistent":{"level":"none","event_collector_batch_count":count}});
            assert_eq!(Spec::from_consistent(&replica).unwrap(), None);
            replica["consistent"]["level"] = json!("eventual");
            assert!(Spec::from_consistent(&replica).is_err());
        }
        assert!(Spec::redo(Some(8193)).is_err());
    }
    #[test]
    fn native_batch_limits_match_actual_go_dynamic_stream_batches() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/event-collector-batch-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 10);
        for case in fixture["cases"].as_array().unwrap() {
            let limits = Limits::new(
                case["count"].as_i64().unwrap(),
                case["bytes"].as_i64().unwrap(),
            );
            let extra = case["event_extra_size"].as_u64().unwrap();
            let mut batches = Vec::<Vec<Value>>::new();
            let mut batch = Vec::new();
            let mut bytes = 0;
            let class = |event: &Value| Class {
                group: event["group"].as_u64().unwrap() as u8,
                batchable: event["kind"] != "control",
            };
            for event in case["input"].as_array().unwrap() {
                if !batch.is_empty()
                    && !limits.may_append(batch.len(), bytes, class(&batch[0]), class(event))
                {
                    batches.push(std::mem::take(&mut batch));
                    bytes = 0;
                }
                batch.push(event.clone());
                // This test uses the actual Go event sizes including its
                // measured wrapper, rather than Rust allocation sizes.
                bytes += event["size"].as_u64().unwrap() + extra;
            }
            if !batch.is_empty() {
                batches.push(batch);
            }
            assert_eq!(json!(batches), case["batches"], "{}", case["name"]);
        }
    }

    #[test]
    fn optional_native_batch_limits_preserve_zero_and_sink_inheritance() {
        assert_eq!(Spec::from_replica(&json!({})).unwrap(), None);
        for (replica, expected) in [
            (
                json!({"event_collector_batch_count":0}),
                Limits::new(0, 4096),
            ),
            (json!({"event_collector_batch_bytes":0}), Limits::new(15, 0)),
            (
                json!({"event_collector_batch_count":3,"event_collector_batch_bytes":19}),
                Limits::new(3, 19),
            ),
        ] {
            let spec = Spec::from_replica(&replica).unwrap().unwrap();
            assert_eq!(spec.resolve(15, 4096), expected);
            assert_eq!(serde_json::from_value::<Spec>(json!(spec)).unwrap(), spec);
        }
        for replica in [
            json!({"event_collector_batch_count":-1}),
            json!({"event_collector_batch_count":8193}),
            json!({"event_collector_batch_count":"3"}),
            json!({"event_collector_batch_bytes":-1}),
            json!({"event_collector_batch_bytes":true}),
            json!({"event_collector_batch_bytes":u64::MAX}),
        ] {
            assert!(Spec::from_replica(&replica).is_err(), "{replica}");
        }
    }
