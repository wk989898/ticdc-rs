    use super::*;
    #[test]
    fn native_cron_masks_delays_and_calendar_transitions() {
        let mut samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/storage-cleanup-native.json"
        ))
        .unwrap();
        samples.extend(
            serde_json::from_str::<Vec<serde_json::Value>>(include_str!(
                "../../../../../tests/fixtures/storage-cron-wide-step-native.json"
            ))
            .unwrap(),
        );
        let mut count = 0;
        for v in samples.iter().filter(|v| v["kind"] == "cron") {
            count += 1;
            let result = Schedule::parse(v["spec"].as_str().unwrap());
            assert_eq!(result.is_ok(), v["valid"].as_bool().unwrap(), "{v}");
            let Ok(schedule) = result else { continue };
            match &schedule {
                Schedule::Fields(mask) => assert_eq!(serde_json::json!(mask), v["masks"], "{v}"),
                Schedule::Every(seconds) => assert_eq!(
                    *seconds * 1_000_000_000,
                    v["delay_ns"].as_i64().unwrap(),
                    "{v}"
                ),
            }
            let zone: Tz = v["zone"].as_str().unwrap().parse().unwrap();
            let mut after = DateTime::parse_from_rfc3339(v["after"].as_str().unwrap())
                .unwrap()
                .with_timezone(&zone);
            for expected in v["next_ms"].as_array().unwrap() {
                let next = schedule.next(after);
                assert_eq!(next.map(|t| t.timestamp_millis()), expected.as_i64(), "{v}");
                if let Some(next) = next {
                    after = next
                } else {
                    break;
                }
            }
        }
        assert_eq!(count, 166);
    }
