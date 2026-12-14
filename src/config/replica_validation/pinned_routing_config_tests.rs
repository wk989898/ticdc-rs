use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-routing-config-cases.json"
    ))
    .unwrap()
}

fn rows(root: &str) -> Vec<Value> {
    fixture()["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .cloned()
        .collect()
}

fn outcome(result: Result<()>, row: &Value) {
    match result {
        Ok(()) => {
            assert_eq!(row["error"], "");
            assert!(row["code"].is_null());
        }
        Err(error) => {
            assert_eq!(
                error.to_string(),
                row["error"].as_str().unwrap(),
                "{}",
                row["test"]
            );
            assert_eq!(error.code, row["code"].as_str());
        }
    }
}

#[test]
fn pinned_go_table_route_preserves_every_original_result_and_field() {
    let cases = rows("TestValidateTableRoute");
    assert_eq!(cases.len(), 3);
    for row in cases {
        let sink = json!({"dispatchers":row["rules_before"]});
        outcome(validate_table_route(&sink), &row);
        assert_eq!(sink["dispatchers"], row["rules_after"]);
    }
}

#[test]
fn pinned_go_routing_expression_accepts_every_original_literal_and_placeholder() {
    let cases = rows("TestValidateRoutingExpression");
    assert_eq!(cases.len(), 14);
    for row in cases {
        outcome(
            validate_routing_expression(
                row["field"].as_str().unwrap(),
                row["expression"].as_str().unwrap(),
            ),
            &row,
        );
    }
}

#[test]
fn pinned_go_routing_expression_rejects_every_original_invalid_expression_with_native_code() {
    let cases = rows("TestValidateRoutingExpressionRejectsInvalidExpressions");
    assert_eq!(cases.len(), 11);
    for row in cases {
        let error = validate_routing_expression(
            row["field"].as_str().unwrap(),
            row["expression"].as_str().unwrap(),
        )
        .unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrInvalidTableRoutingRule"));
        outcome(Err(error), &row);
    }
}

#[test]
fn routing_error_arguments_preserve_actual_go_unicode_and_control_diagnostics() {
    let cases = rows("TestCodexRoutingQuotationSupplement");
    assert_eq!(cases.len(), 18);
    for row in cases {
        outcome(
            validate_routing_expression(
                row["field"].as_str().unwrap(),
                row["expression"].as_str().unwrap(),
            ),
            &row,
        );
    }
}

#[test]
fn routing_quoted_bytes_preserve_go_controls_unicode_and_invalid_utf8() {
    use base64::Engine;
    let quotation: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/go-routing-string-quotation.json"
    ))
    .unwrap();
    let cases = quotation["quote_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 7);
    for row in cases {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(row["bytes"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            go_quote::quote_bytes(&bytes),
            row["quoted"].as_str().unwrap()
        );
    }
}

#[tokio::test]
async fn routing_field_errors_survive_complete_native_request_validation() {
    let cases = rows("TestValidateTableRoute");
    assert_eq!(cases.len(), 3);
    for row in cases {
        let request = json!({"sink_uri":"mysql://localhost:3306/test", "replica_config":{"sink":{"dispatchers":row["rules_before"]}}});
        let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        let result = prepare(&bound, |_| async {
            panic!("routing validation must not open storage")
        })
        .await;
        outcome(result.map(|_| ()), &row);
    }
}
