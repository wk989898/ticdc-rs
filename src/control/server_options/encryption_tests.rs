use super::Options;

fn defaults() -> Options {
    Options::parse(&[]).unwrap().unwrap()
}

#[test]
fn original_server_config_exposes_encryption_at_root_and_leaves_debug_without_it() {
    // Accessing this typed field checks the Go reflection "field exists" case;
    // actual TOML decoding checks the tag's root placement.
    let mut options = defaults();
    assert!(options.encryption.is_some());
    options
        .apply_config("[encryption]\nenable-encryption = true\n")
        .unwrap();
    assert!(options.encryption.as_ref().unwrap().enable_encryption);
    options
        .apply_config("[debug.encryption]\nenable-encryption = false\n")
        .unwrap();
    assert!(options.encryption.as_ref().unwrap().enable_encryption);
}

#[test]
fn original_server_config_decodes_encryption_and_aws_kms_at_root() {
    let directory =
        std::env::temp_dir().join(format!("encryption-config-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("server.toml");
    std::fs::write(&path, "[encryption]\nenable-encryption = true\nmeta-refresh-interval = \"2h\"\nmeta-cache-ttl = \"30m\"\nallow-degrade-on-error = false\n\n[encryption.kms.aws]\nregion = \"us-west-2\"\n").unwrap();
    let options = Options::parse(&["--config".into(), path.to_str().unwrap().into()]);
    std::fs::remove_dir_all(directory).unwrap();
    let config = options.unwrap().unwrap().encryption.unwrap();
    assert!(config.enable_encryption);
    assert_eq!(config.meta_refresh_interval, 7_200_000_000_000);
    assert_eq!(config.meta_cache_ttl, 1_800_000_000_000);
    assert!(!config.allow_degrade_on_error);
    assert_eq!(config.kms.unwrap().aws.unwrap().region, "us-west-2");
}

#[test]
fn original_server_config_restores_default_encryption_when_absent() {
    let mut options = defaults();
    let expected = options.encryption.clone();
    assert!(expected.is_some());
    options.encryption = None;
    options.normalize_encryption();
    assert_eq!(options.encryption, expected);
    let config = options.encryption.unwrap();
    assert!(!config.enable_encryption);
    assert_eq!(config.meta_refresh_interval, 3_600_000_000_000);
    assert_eq!(config.meta_cache_ttl, 3_600_000_000_000);
    assert!(config.allow_degrade_on_error);
    let kms = config.kms.unwrap();
    assert!(kms.aws.is_some() && kms.gcp.is_some());
}

#[test]
fn root_encryption_decodes_casefolded_provider_fields_and_keeps_secrets_out_of_debug() {
    let mut options = defaults();
    options.apply_config("[ENCRYPTION]\nMETA-REFRESH-INTERVAL = \"-1s\"\n[ENCRYPTION.\"KMſ\".\"AWſ\"]\nREGION = \"mock-region\"\n\"ſecret-access-Key\" = \"mock-secret\"\naccess-key = \"mock-access\"\nsession-token = \"mock-token\"\n[ENCRYPTION.kms.gcp]\ncredentials-json = \"mock-json\"\n").unwrap();
    let config = options.encryption.as_ref().unwrap();
    assert_eq!(config.meta_refresh_interval, -1_000_000_000);
    let kms = config.kms.as_ref().unwrap();
    assert_eq!(kms.aws.as_ref().unwrap().region, "mock-region");
    assert_eq!(kms.aws.as_ref().unwrap().secret_access_key, "mock-secret");
    assert_eq!(kms.gcp.as_ref().unwrap().credentials_json, "mock-json");
    let debug = format!("{config:?}");
    for secret in ["mock-secret", "mock-access", "mock-token", "mock-json"] {
        assert!(!debug.contains(secret));
    }
    assert!(options
        .apply_config("[encryption]\nunknown = true\n")
        .is_err());
    assert!(options
        .apply_config("[encryption]\nmeta-cache-ttl = \"bad duration\"\n")
        .is_err());
    assert!(options
        .apply_config("[encryption]\nenable-encryption = 1\n")
        .is_err());
}

#[test]
fn cmek_server_config_accepts_event_service_threshold_with_kms_settings() {
    let mut options = defaults();
    options
        .apply_config(include_str!(
            "../../../tests/integration_tests/cmek_keyspace/conf/cdc_valid.toml"
        ))
        .unwrap();
    assert_eq!(options.large_txn_threshold, 1 << 20);
    assert!(options.encryption.unwrap().enable_encryption);
}
