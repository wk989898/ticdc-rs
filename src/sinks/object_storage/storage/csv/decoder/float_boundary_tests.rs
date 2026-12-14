use super::*;
use serde_json::json;
use std::io::{BufReader, Cursor};

#[test]
fn streaming_float_materialization_matches_all_native_bits_syntax_and_range_errors() {
    let mut converted = 0;
    let mut rejected = 0;
    let mut per_type = [[0usize; 2]; 2];
    for line in include_str!("../../../../../../tests/fixtures/csv-float-native-matrix-go.jsonl").lines()
    {
        let go: Value = serde_json::from_str(line).unwrap();
        if go["kind"] != "scalar" {
            continue;
        }
        let input = go["input"].as_str().unwrap();
        let tp = go["field_type"]["Tp"].as_u64().unwrap();
        let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
            {"id":1,"name":{"O":"f","L":"f"},"type":go["field_type"]}
        ]});
        let csv = format!(
            "\"I\",\"matrix\",\"float_ref\",1,\"{}\"\n",
            input.replace('"', "\"\"")
        );
        let mut decoder = Decoder::new(
            Config {
                include_commit_ts: true,
                ..Config::default()
            },
            metadata.clone(),
            "float_ref",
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
                ("float_ref", "matrix")
            );
            assert_eq!(event.commit_ts, 1);
            assert_eq!(event.columns.len(), 1);
            assert_eq!(event.columns[0].mysql_type, tp);
            let bits = match &event.columns[0].value {
                Scalar::Float32(value) if tp == 4 => u64::from(value.to_bits()),
                Scalar::Float64(value) if tp == 5 => value.to_bits(),
                other => panic!("{}: invalid native float {other:?}", go["label"]),
            };
            assert_eq!(Some(bits), go["float_bits"].as_u64(), "{}", go["label"]);
            converted += 1;
            per_type[(tp - 4) as usize][0] += 1;
        } else {
            assert!(result.is_err(), "{} input={input:?}", go["label"]);
            assert_eq!(go["error_stage"], "conversion");
            rejected += 1;
            per_type[(tp - 4) as usize][1] += 1;
        }
        assert!(!decoder.has_next().unwrap());
    }
    assert_eq!((converted, rejected), (1521, 481));
    assert_eq!(per_type, [[657, 344], [864, 137]]);
    println!(
        "CSV_FLOAT_NATIVE_MATRIX {}",
        json!({"cases":2002,"successful_native_bits":converted,"native_conversion_errors":rejected,"per_type_success_error_counts":per_type,"one_byte_streaming":true,"new_original_root_credit":0})
    );
}
