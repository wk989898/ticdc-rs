//! Preserve observed native calls and URI precedence from the original Go tests.
//! The transaction root includes validation and its following split getter.
use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-sink-uri-cases.json"
    ))
    .unwrap()
}

fn assert_outcome<T>(result: Result<T>, value: &Value, row: &Value) {
    match result {
        Ok(_) => assert_eq!(row["error"], "", "{}", row["sink_uri"]),
        Err(error) => {
            assert_eq!(error.to_string(), row["error"], "{}", row["sink_uri"]);
            assert_eq!(error.code, row["code"].as_str(), "{}", row["sink_uri"]);
        }
    }
    assert_eq!(
        json!({"protocol": value["protocol"], "transaction_atomicity": value["transaction_atomicity"]}),
        row["output"],
        "{}",
        row["sink_uri"]
    );
}

#[test]
fn pinned_go_sink_uri_preserves_protocol_precedence_and_native_errors() {
    let data = fixture();
    assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
    let mut count = 0;
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] != "uri" {
            continue;
        }
        assert_eq!(row["root"], "TestValidateProtocol");
        let mut value = row["input"].clone();
        let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
        let result = sink_uri(&mut value, &uri);
        assert_outcome(result, &value, row);
        count += 1;
    }
    assert_eq!(count, 5);
}

#[test]
fn pinned_go_transaction_validation_preserves_native_errors_and_state() {
    let data = fixture();
    let (mut adjustments, mut getters) = (0, 0);
    let mut previous_atomicity: Option<String> = None;
    for row in data["observations"].as_array().unwrap() {
        if row["root"] != "TestValidateTxnAtomicity" {
            continue;
        }
        if row["kind"] == "split" {
            let level = previous_atomicity
                .take()
                .expect("getter follows successful validation");
            assert_eq!(row["atomicity"], level);
            let split = AtomicityLevel(&level).should_split_txn();
            assert_eq!(row["split"], split);
            println!(
                "SINK_CONFIG_ORIGINAL_WITNESS {}",
                json!({
                    "root": row["root"], "sequence": row["sequence"], "kind": "split",
                    "atomicity": level, "split": split,
                })
            );
            getters += 1;
            continue;
        }
        assert_eq!(row["kind"], "adjust");
        let mut value = row["input"].clone();
        let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
        let result = sink(&mut value, &uri);
        previous_atomicity = result
            .is_ok()
            .then(|| text(&value["transaction_atomicity"]).to_owned());
        let error = result
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default();
        let code = result.as_ref().err().and_then(|error| error.code);
        assert_outcome(result, &value, row);
        println!(
            "SINK_CONFIG_ORIGINAL_WITNESS {}",
            json!({
                "root": row["root"], "sequence": row["sequence"], "kind": "adjust",
                "input": row["input"], "sink_uri": row["sink_uri"], "error": error, "code": code,
                "output": {"protocol": value["protocol"], "transaction_atomicity": value["transaction_atomicity"]},
            })
        );
        adjustments += 1;
    }
    assert_eq!((adjustments, getters), (15, 7));
}

#[tokio::test]
async fn pinned_go_sink_uri_diagnostics_survive_complete_native_binding() {
    let data = fixture();
    let mut count = 0;
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] == "split" {
            continue;
        }
        let request = json!({
            "sink_uri": row["sink_uri"],
            "replica_config": {"sink": row["input"]},
        });
        let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        let result = prepare(&bound, |_| async {
            panic!("original sink-URI cases disable consistency storage checks")
        })
        .await;
        match result {
            Ok(prepared) => assert_outcome(Ok(()), &prepared.replica["sink"], row),
            Err(error) => {
                assert_eq!(error.stage, "validate");
                // Original URI parsing mutates the sink before reporting errors.
                // The public prepare call returns only the error in this case.
                assert_eq!(error.to_string(), row["error"], "{}", row["sink_uri"]);
                assert_eq!(error.code, row["code"].as_str(), "{}", row["sink_uri"]);
            }
        }
        count += 1;
    }
    assert_eq!(count, 20);
}
