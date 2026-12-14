//! The pinned Go ReplicaConfig and redo storage-option assertions.
use super::*;

fn reference(name: &str) -> Value {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/redo-io-options-native.json"
    ))
    .unwrap();
    rows.into_iter().find(|row| row["name"] == name).unwrap()
}

fn witness(name: &str, result: &Result<()>, fields: Value) {
    let mut row = json!({
        "name":name, "success":result.is_ok(),
        "code":result.as_ref().err().and_then(|error| error.code),
    });
    for (key, value) in fields.as_object().unwrap() {
        row[key] = value.clone();
    }
    let expected = reference(name);
    for (key, value) in row.as_object().unwrap() {
        assert_eq!(expected[key], *value, "{name}.{key}");
    }
    println!("REDO_IO_WITNESS {}", row);
}

fn config(storage: &str) -> Value {
    let mut replica = config_binding::replica_defaults();
    replica["consistent"]["level"] = json!("eventual");
    replica["consistent"]["storage"] = json!(storage);
    replica
}

#[test]
fn original_replica_redo_io_check_defaults_to_enabled() {
    let option = RedoIoCheck::default();
    assert!(option.enabled());
    witness(
        "default-value",
        &Ok(()),
        json!({"enabled":option.enabled()}),
    );
}

#[tokio::test]
async fn original_replica_redo_io_default_checks_missing_s3_bucket() {
    let uri = Uri::parse("blackhole://");
    assert!(uri.is_ok());
    let result = validate_and_adjust(
        config("s3:///redo-test-no-bucket"),
        uri.unwrap(),
        crate::preflight_storage::check,
    )
    .await;
    assert!(result.is_err());
    witness(
        "config-default",
        &result.map(|_| ()),
        json!({"level":"eventual","storage":"s3:///redo-test-no-bucket"}),
    );
}

#[tokio::test]
async fn original_replica_redo_io_check_can_be_disabled_for_cli() {
    let uri = Uri::parse("blackhole://");
    assert!(uri.is_ok());
    let result = validate_and_adjust_with_options(
        config("s3:///redo-test-no-bucket"),
        uri.unwrap(),
        RedoIoCheck::CLI,
        crate::preflight_storage::check,
    )
    .await;
    assert!(result.is_ok());
    let adjusted = result.as_ref().unwrap();
    witness(
        "config-disabled",
        &Ok(()),
        json!({"level":adjusted.replica["consistent"]["level"],
               "storage":adjusted.replica["consistent"]["storage"]}),
    );
}

#[tokio::test]
async fn original_redo_storage_options_skip_only_io_check() {
    let raw = "s3:///redo-test-no-bucket";
    let parsed = Uri::parse(raw);
    assert!(parsed.is_ok());
    let uri = parsed.unwrap();
    let result = validate_redo_storage(
        StorageCheck {
            raw_uri: raw.into(),
            uri,
        },
        false,
        crate::preflight_storage::check,
    )
    .await;
    assert!(result.is_ok());
    witness("redo-disabled", &result, json!({}));
    let result = validate_redo_storage(
        StorageCheck {
            raw_uri: raw.into(),
            uri: Uri::parse(raw).unwrap(),
        },
        true,
        crate::preflight_storage::check,
    )
    .await;
    assert!(result.is_err());
    witness("redo-enabled", &result, json!({}));
}

#[tokio::test]
async fn native_redo_io_nil_and_disabled_options_preserve_structural_checks() {
    for key in [
        "EnableRedoIOCheck",
        "enable_redo_io_check",
        "enable-redo-io-check",
    ] {
        let mut replica = config("s3:///redo-test-no-bucket");
        replica[key] = json!(false);
        let bound = config_binding::bind(
            json!({"sink_uri":"blackhole://","replica_config":replica})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        let result = prepare(&bound, crate::preflight_storage::check).await;
        assert_eq!(
            result.unwrap_err().code,
            Some("CDC:ErrStorageInitialize"),
            "the public API must not accept internal option {key}"
        );
    }
    let option = RedoIoCheck(None);
    assert!(option.clone().enabled());
    let result = validate_and_adjust_with_options(
        config("s3:///redo-test-no-bucket"),
        Uri::parse("blackhole://").unwrap(),
        option,
        crate::preflight_storage::check,
    )
    .await;
    witness(
        "config-nil",
        &result.map(|_| ()),
        json!({"level":"eventual","storage":"s3:///redo-test-no-bucket"}),
    );
    for (flag, option) in [
        ("default", RedoIoCheck::default()),
        ("disabled", RedoIoCheck::CLI),
        ("nil", RedoIoCheck(None)),
    ] {
        for kind in ["unsupported", "malformed", "compression", "blackhole"] {
            let raw = match kind {
                "unsupported" => "unsupported:///redo",
                "malformed" => "s3://bucket/%zz",
                _ => "blackhole://",
            };
            let mut replica = config(raw);
            if kind == "compression" {
                replica["consistent"]["compression"] = json!("snappy");
            }
            let result = validate_and_adjust_with_options(
                replica,
                Uri::parse("blackhole://").unwrap(),
                option,
                |_| async { Err(Error::invalid("unexpected external I/O")) },
            )
            .await;
            witness(
                &format!("edge-{flag}-{kind}"),
                &result.map(|_| ()),
                json!({}),
            );
        }
    }
}
