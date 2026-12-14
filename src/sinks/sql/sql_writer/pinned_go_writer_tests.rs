use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn state(row: &Value) -> &Value {
    &row["data"]["arguments"]["items"][0]["value"]
}
fn duration(state: &Value) -> Duration {
    Duration::from_nanos(
        state["error_caused_safe_mode_duration_ns"]
            .as_u64()
            .unwrap(),
    )
}

#[test]
fn original_duplicate_entry_errors_enter_safe_mode_without_extending_an_active_window() {
    let native = fixture();
    let rows: Vec<_> = native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "operation_Writer.checkIsDuplicateEntryError")
        .collect();
    assert_eq!(rows.len(), 4);
    let feed = "native-writer";
    let mut writer = Writer::default();
    assert_eq!(writer.error_safe_duration, Duration::from_secs(5));
    let mut accepted = 0;
    for row in rows {
        let before = state(row);
        assert!(!before["error_caused_safe_mode"].as_bool().unwrap());
        // The Go root directly clears its mode flag between inputs. An inactive
        // Rust window has no timestamp entry; an old inactive Go timestamp has
        // no effect on the next transition.
        writer.error_safe = false;
        writer.windows.0.lock().unwrap().remove(feed);
        writer.error_safe_duration = duration(before);
        let input = &row["data"]["arguments"]["items"][1];
        let error = if input["go_type"] == "<nil>" {
            None
        } else {
            let error = anyhow::anyhow!(input["value"].as_str().unwrap().to_owned());
            Some(
                if input["go_type"].as_str().unwrap().contains("withStack") {
                    error.context("writer DML transaction")
                } else {
                    error
                },
            )
        };
        let started = Instant::now();
        let actual = writer.observe_duplicate(feed, error.as_ref());
        let finished = Instant::now();
        assert_eq!(
            actual,
            row["data"]["returns"]["items"][0]["value"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(
            writer.error_safe,
            row["data"]["after"]["value"]["error_caused_safe_mode"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(writer.safe(false, 9, 9), writer.error_safe);
        if actual {
            accepted += 1;
            let stamp = writer.windows.0.lock().unwrap()[feed];
            // Go compares LastErrorTime with the time immediately before the
            // operation. Compare each runtime's own clock, not absolute dates.
            assert!(stamp >= started && stamp <= finished);
            assert!(writer.observe_duplicate(feed, error.as_ref()));
            assert_eq!(writer.windows.0.lock().unwrap()[feed], stamp);
        } else {
            assert!(!writer.windows.0.lock().unwrap().contains_key(feed));
        }
    }
    assert_eq!(accepted, 2);
}

#[test]
fn original_safe_mode_expiry_preserves_the_configured_duration_and_strict_boundary() {
    let native = fixture();
    let rows: Vec<_> = native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "operation_Writer.updateIsInErrorCausedSafeMode")
        .collect();
    assert_eq!(rows.len(), 4);
    let feed = "native-writer";
    let mut writer = Writer::default();
    let mut outcomes = Vec::new();
    for row in rows {
        let before = state(row);
        writer.error_safe = before["error_caused_safe_mode"].as_bool().unwrap();
        writer.error_safe_duration = duration(before);
        let now = Instant::now();
        let mut windows = writer.windows.0.lock().unwrap();
        windows.remove(feed);
        if writer.error_safe {
            let call_ns: i128 = row["data"]["started_at"]["unix_nano"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            let last_ns: i128 = before["last_error_caused_safe_mode_time"]["unix_nano"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            let elapsed = Duration::from_nanos(u64::try_from((call_ns - last_ns).max(0)).unwrap());
            windows.insert(feed.into(), now.checked_sub(elapsed).unwrap());
        }
        drop(windows);
        writer.begin(feed);
        let expected = row["data"]["after"]["value"]["error_caused_safe_mode"]
            .as_bool()
            .unwrap();
        assert_eq!(writer.error_safe, expected);
        assert_eq!(writer.safe(false, 10, 10), expected);
        outcomes.push(expected);
    }
    assert_eq!(outcomes, [false, true, false, false]);
    // Supplemental exact boundary for the same > comparison in the native
    // source; this does not create another original root.
    let windows = Windows::default();
    let base = Instant::now();
    let duration = Duration::from_secs(10);
    windows.enter_for(feed, base, duration);
    windows.enter_for(feed, base + Duration::from_secs(4), duration);
    assert!(windows.active_for(feed, base + duration, duration));
    assert!(!windows.active_for(feed, base + duration + Duration::from_nanos(1), duration));
}
