    use super::*;
    use serde_json::json;

    #[test]
    fn min_isr_configuration_results_match_actual_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/kafka-replication-config-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 72);
        for row in rows {
            let raw = row["raw_hex"].as_str().unwrap();
            let bytes: Vec<_> = (0..raw.len())
                .step_by(2)
                .map(|index| u8::from_str_radix(&raw[index..index + 2], 16).unwrap())
                .collect();
            let result =
                if row["acks"] != acks::ALL || row["found"] == false || row["lookup_error"] == true
                {
                    Ok(())
                } else {
                    validate(row["replication_factor"].as_i64().unwrap() as i32, &bytes)
                };
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let code = result
                .as_ref()
                .err()
                .map(|error| {
                    if error.is::<Error>() {
                        "CDC:ErrKafkaAdminAPI"
                    } else if error.is::<retry::Error>() {
                        "CDC:ErrKafkaInvalidConfig"
                    } else {
                        panic!("unexpected error: {error:#}")
                    }
                })
                .unwrap_or_default();
            assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            assert_eq!(code, row["error_code"].as_str().unwrap(), "{row}");
            println!(
                "KAFKA_REPLICATION_CONFIG {}",
                json!({"index":row["index"],"error_nil":result.is_ok(),"error":error,"error_code":code})
            );
        }
    }
