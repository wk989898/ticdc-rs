use super::*;
use serde_json::json;
use std::io::{BufReader, Cursor};

#[test]
fn streaming_decimal_materialization_matches_native_values_capacity_and_rejections() {
    let mut converted = 0;
    let mut rejected = 0;
    let mut rowcodec_rejections = 0;
    for line in
        include_str!("../../../../../../tests/fixtures/csv-decimal-native-matrix-go.jsonl").lines()
    {
        let go: Value = serde_json::from_str(line).unwrap();
        if go["kind"] != "scalar" {
            continue;
        }
        let input = go["input"].as_str().unwrap();
        let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
            {"id":1,"name":{"O":"d","L":"d"},"type":go["field_type"]}
        ]});
        let config = Config {
            include_commit_ts: true,
            ..Config::default()
        };
        let csv = format!(
            "\"I\",\"matrix\",\"decimal_ref\",1,\"{}\"\n",
            input.replace('"', "\"\"")
        );
        let mut decoder = Decoder::new(
            config,
            metadata.clone(),
            "decimal_ref",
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
                ("decimal_ref", "matrix")
            );
            assert_eq!(event.commit_ts, 1);
            assert_eq!(event.columns.len(), 1);
            assert_eq!(event.columns[0].mysql_type, 246);
            assert_eq!(
                event.columns[0].value,
                Scalar::Decimal(go["native_text"].as_str().unwrap().into()),
                "{}",
                go["label"]
            );
            converted += 1;
            if go["completed"] != true {
                // TiCDC's conversion and native Chunk accept these values.
                // A later rowcodec scale limit is a separate operation.
                assert_eq!(go["error_stage"], "rowcodec");
                rowcodec_rejections += 1;
            }
        } else {
            assert!(result.is_err(), "{} input={input:?}", go["label"]);
            assert_eq!(go["error_stage"], "conversion");
            rejected += 1;
        }
        assert!(!decoder.has_next().unwrap());
    }
    assert_eq!((converted, rejected, rowcodec_rejections), (673, 687, 103));
    println!(
        "CSV_DECIMAL_NATIVE_MATRIX {}",
        json!({"cases":1360,"successful_native_values":converted,"native_conversion_failures":rejected,"separate_native_rowcodec_scale_failures":rowcodec_rejections,"one_byte_streaming":true,"new_original_root_credit":0})
    );
}
