use super::*;
use serde_json::json;
use std::io::{BufReader, Cursor};

#[test]
fn streaming_temporal_materialization_matches_native_components_micros_and_rejections() {
    let mut converted = 0;
    let mut rejected = 0;
    let mut per_type = [[0usize; 2]; 4];
    let mut dates_with_time = 0;
    // Rust lines splits physical LF/CRLF, preserving literal Unicode NEL in a
    // JSON string. The independent Go reader verifies those records unchanged.
    for line in
        include_str!("../../../../../../tests/fixtures/csv-temporal-native-matrices-go.jsonl").lines()
    {
        let go: Value = serde_json::from_str(line).unwrap();
        if go["kind"] != "scalar" {
            continue;
        }
        let input = go["input"].as_str().unwrap();
        let tp = go["field_type"]["Tp"].as_u64().unwrap();
        let index = match tp {
            7 => 0,
            10 => 1,
            12 => 2,
            11 => 3,
            _ => panic!("unexpected native type"),
        };
        let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
            {"id":1,"name":{"O":"t","L":"t"},"type":go["field_type"]}
        ]});
        let csv = format!(
            "\"I\",\"matrix\",\"temporal_ref\",1,\"{}\"\n",
            input.replace('"', "\"\"")
        );
        let mut decoder = Decoder::new(
            Config {
                include_commit_ts: true,
                ..Config::default()
            },
            metadata.clone(),
            "temporal_ref",
            BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
            "\n",
            4096,
        )
        .unwrap();
        assert!(decoder.has_next().unwrap(), "{}", go["label"]);
        let message = decoder.next_message().unwrap();
        assert_eq!(
            message.record.columns,
            [Some(input.as_bytes().to_vec())],
            "{}",
            go["label"]
        );
        assert_eq!(message.record.commit_ts, 1);
        let result = message.materialize();
        if go["conversion_completed"] == true {
            let event =
                result.unwrap_or_else(|error| panic!("{} input={input:?}: {error:#}", go["label"]));
            assert_eq!(event.table_info(), &metadata);
            assert_eq!(
                (event.schema.as_str(), event.table.as_str()),
                ("temporal_ref", "matrix")
            );
            assert_eq!(event.commit_ts, 1);
            assert_eq!(event.columns.len(), 1);
            assert_eq!(event.columns[0].mysql_type, tp);
            match &event.columns[0].value {
                Scalar::DateTime(v) if tp != 11 => {
                    assert_eq!(
                        json!([v.year, v.month, v.day, v.hour, v.minute, v.second, v.micro]),
                        go["time_components"],
                        "{}",
                        go["label"]
                    );
                    if tp == 10 && (v.hour != 0 || v.minute != 0 || v.second != 0 || v.micro != 0) {
                        dates_with_time += 1;
                    }
                }
                Scalar::DurationMicros(value) if tp == 11 => assert_eq!(
                    Some(*value),
                    go["duration_micros"].as_i64(),
                    "{}",
                    go["label"]
                ),
                other => panic!(
                    "{}: unexpected native temporal value {other:?}",
                    go["label"]
                ),
            }
            converted += 1;
            per_type[index][0] += 1;
        } else {
            assert!(result.is_err(), "{} input={input:?}", go["label"]);
            assert_eq!(go["error_stage"], "conversion");
            rejected += 1;
            per_type[index][1] += 1;
        }
        assert!(!decoder.has_next().unwrap());
    }
    assert_eq!((converted, rejected), (3347, 6621));
    assert_eq!(
        per_type,
        [[659, 2323], [1146, 1836], [1146, 1836], [396, 626]]
    );
    assert!(dates_with_time > 356);
    println!(
        "CSV_TEMPORAL_NATIVE_MATRICES {}",
        json!({"cases":9968,"successful_native_values":converted,"native_conversion_errors":rejected,"per_type_success_error_counts":per_type,"native_DATE_values_retaining_time":dates_with_time,"one_byte_streaming":true,"new_original_root_credit":0})
    );
}
