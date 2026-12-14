use super::*;

fn original() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/codec-config-original-assertions.json"
    ))
    .unwrap()
}

fn assert_values(actual: &Limits, expected: &Value) {
    assert_eq!(
        actual.max_message_bytes,
        expected["max_message_bytes"].as_i64().unwrap()
    );
    assert_eq!(
        actual.max_batch_size,
        expected["max_batch_size"].as_i64().unwrap()
    );
}

fn assert_error(result: &Result<(), Error>, nil: bool, code: &Value, text: &Value) {
    assert_eq!(result.is_ok(), nil, "{result:?}");
    if let Err(error) = result {
        assert_eq!(error.code, code.as_str().unwrap());
        assert_eq!(error.to_string(), text.as_str().unwrap());
    }
}

fn verify_original(root: &str, expected_assertions: usize, expected_calls: usize) {
    let fixture = original();
    assert_eq!(fixture["original_assertions"], 9);
    assert_eq!(fixture["config_calls"], 3);
    let rows: Vec<_> = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .collect();
    assert_eq!(rows.len(), expected_assertions + expected_calls);
    let uri = rows
        .iter()
        .find(|row| row["helper"] == "Apply")
        .map(|row| Uri::parse(row["uri"].as_str().unwrap()));
    let mut last: Option<Result<(), Error>> = None;
    let (mut assertions, mut calls) = (0, 0);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"], index + 1);
        if row["kind"] == "config_call" {
            let mut limits = Limits::default();
            let result = match row["helper"].as_str().unwrap() {
                "Apply" => {
                    assert_values(&limits, &row["before"]);
                    limits.apply(uri.as_ref().unwrap().as_ref().unwrap(), None)
                }
                "Validate" => {
                    // Preserve the original cfg := NewConfig followed by the
                    // two case-table assignments, including both defaults.
                    match calls {
                        0 => limits.max_message_bytes = 0,
                        1 => limits.max_batch_size = 0,
                        _ => panic!("unknown original adjustment"),
                    }
                    assert_values(&limits, &row["before"]);
                    limits.validate()
                }
                other => panic!("unmapped original method {other}"),
            };
            assert_values(&limits, &row["after"]);
            assert_error(
                &result,
                row["error_nil"].as_bool().unwrap(),
                &row["error_code"],
                &row["error"],
            );
            last = Some(result);
            calls += 1;
            continue;
        }
        assertions += 1;
        match row["helper"].as_str().unwrap() {
            "NoError" => {
                assert_eq!(row["nil"], true);
                assert!(uri.as_ref().unwrap().is_ok());
            }
            "True" => {
                assert_eq!(row["actual"], true);
                assert!(!last.as_ref().unwrap().as_ref().unwrap_err().code.is_empty());
            }
            "Equal" => {
                assert_eq!(row["expected"], row["actual"]);
                assert_eq!(
                    last.as_ref().unwrap().as_ref().unwrap_err().code,
                    row["expected"].as_str().unwrap()
                );
            }
            "ErrorContains" => {
                assert!(fixture["expected_error_contains"]
                    .as_array()
                    .unwrap()
                    .contains(&row["expected"]));
                assert!(last
                    .as_ref()
                    .unwrap()
                    .as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains(row["expected"].as_str().unwrap()));
            }
            other => panic!("unmapped original assertion {other}"),
        }
    }
    assert_eq!((assertions, calls), (expected_assertions, expected_calls));
}

#[test]
fn original_apply_returns_sink_invalid_config_for_query_binding_error() {
    verify_original(
        "TestApplyReturnsSinkInvalidConfigForQueryBindingError",
        3,
        1,
    );
}

#[test]
fn original_validate_message_limits() {
    verify_original("TestValidateMessageLimits", 6, 2);
}

#[test]
fn actual_go_codec_limit_boundaries_and_query_binding() {
    let fixture = original();
    let rows = fixture["supplemental_observations"].as_array().unwrap();
    assert!(rows.len() >= 108);
    for row in rows {
        let before = &row["before"];
        let mut limits = Limits {
            max_message_bytes: before["max_message_bytes"].as_i64().unwrap(),
            max_batch_size: before["max_batch_size"].as_i64().unwrap(),
        };
        let result = match row["helper"].as_str().unwrap() {
            "Apply" => limits.apply(&Uri::parse(row["uri"].as_str().unwrap()).unwrap(), None),
            "Validate" => limits.validate(),
            other => panic!("unmapped additional Go method {other}"),
        };
        assert_values(&limits, &row["after"]);
        assert_error(
            &result,
            row["error_nil"].as_bool().unwrap(),
            &row["error_code"],
            &row["error"],
        );
    }
}

#[test]
fn actual_go_api_file_uri_and_producer_limit_precedence() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/codec-file-limit-api-witnesses.json"
    ))
    .unwrap();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 252);
    for row in rows {
        let uri = Uri::parse(row["uri"].as_str().unwrap()).unwrap();
        let mut limits = Limits::default();
        assert_values(&limits, &row["before"]);
        let result = limits.apply(&uri, Some(&row["file_config"]));
        let error = &row["apply_error"];
        assert_error(
            &result,
            error["nil"].as_bool().unwrap(),
            &error["code"],
            &error["message"],
        );
        assert_values(&limits, &row["after"]);
        if result.is_ok() {
            let error = &row["validation_error"];
            assert_error(
                &limits.validate(),
                error["nil"].as_bool().unwrap(),
                &error["code"],
                &error["message"],
            );
            // The real Go sink helper replaces the requested byte limit with
            // its supplied producer limit after applying file and URI values.
            limits.max_message_bytes = row["producer_limit"].as_i64().unwrap();
        }
        let helper_result = result.and_then(|_| limits.validate());
        assert_eq!(
            helper_result.is_ok(),
            row["helper_error"]["nil"].as_bool().unwrap()
        );
        if let Err(error) = helper_result {
            assert_eq!(row["helper_error"]["code"], "CDC:ErrSinkInvalidConfig");
            assert!(row["helper_error"]["message"]
                .as_str()
                .unwrap()
                .contains(&error.to_string()));
        } else {
            assert_values(&limits, &row["helper_config"]);
        }
    }
}
