use super::*;

fn check_original_bootstrap_config(root: &str, at_start: bool) -> usize {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let mut checked = 0;
    for row in fixture["observations"].as_array().unwrap() {
        if row["root"] != root {
            continue;
        }
        let mut sink = row["input"].clone();
        let start = sink
            .as_object_mut()
            .unwrap()
            .remove("send_all_bootstrap_at_start")
            .unwrap();
        sink["send-all-bootstrap-at-start"] = start;
        let replica = json!({"sink": sink});
        // The original getter accepts an unvalidated SinkConfig, including a
        // nil protocol. Use the production protocol selector before asking the
        // periodic/startup predicates; full Kafka construction validates more.
        let mut cfg = Config::default();
        cfg.apply_replica(&replica).unwrap();
        let selected = cfg.for_protocol(row["input"]["protocol"].as_str());
        let actual = selected.as_ref().is_some_and(|cfg| {
            if at_start {
                cfg.bootstrap_at_start_enabled()
            } else {
                cfg.bootstrap_enabled()
            }
        });
        assert_eq!(actual, row["enabled"].as_bool().unwrap(), "{row}");
        let constructed = crate::mq::Spec::native("kafka://127.0.0.1:9092/events", &replica);
        if row["input"]["protocol"].is_null() {
            assert!(constructed
                .unwrap_err()
                .to_string()
                .contains("unknown Kafka protocol"));
        } else {
            let crate::mq::Spec::Kafka(spec) = constructed.unwrap() else {
                panic!("expected the native Kafka sink");
            };
            assert_eq!(spec.simple, selected);
        }
        checked += 1;
    }
    checked
}

#[test]
fn original_simple_bootstrap_gates_preserve_default_protocol_and_zero_count() {
    assert_eq!(
        check_original_bootstrap_config("TestShouldSendBootstrapMsg", false),
        3
    );
}

#[test]
fn original_simple_bootstrap_start_preserves_false_and_true_requests() {
    assert_eq!(
        check_original_bootstrap_config("TestShouldSendAllBootstrapAtStart", true),
        2
    );
}
#[test]
fn native_json_all_types_schema_controls_rows_and_exact_bytes() {
    if utc_oracle("simple::tests::native_json_all_types_schema_controls_rows_and_exact_bytes") {
        return;
    }
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/simple-native.json")).unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 42);
    let cfg = Config::default();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
        let hex = case["raw"].as_str().unwrap();
        let raw = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &raw).unwrap();
        for record in case["messages"].as_array().unwrap() {
            let expected = &record["expected"];
            let build = expected["buildTs"].as_i64().unwrap();
            let kind = record["kind"].as_str().unwrap();
            let message = match kind {
                "watermark" => watermark(470232271403876354, &cfg, build).unwrap(),
                "bootstrap" => bootstrap(&table, &cfg, 100_000_000, build).unwrap(),
                "INSERT" | "UPDATE" | "DELETE" => row_values(
                    &table,
                    42,
                    470232271403876354,
                    if kind != "DELETE" {
                        Some(&values)
                    } else {
                        None
                    },
                    if kind != "INSERT" {
                        Some(&values)
                    } else {
                        None
                    },
                    Some(Checksum {
                        version: 1,
                        corrupted: false,
                        current: 123,
                        previous: 456,
                    }),
                    &cfg,
                    100_000_000,
                    None,
                    build,
                )
                .unwrap(),
                _ => ddl(
                    kind.parse::<u64>().unwrap(),
                    "ALTER TABLE simple.items ADD COLUMN n INT",
                    470232271403876354,
                    Some(&table),
                    None,
                    &cfg,
                    100_000_000,
                    build,
                )
                .unwrap(),
            };
            assert!(message.key.is_empty());
            let actual: Value = serde_json::from_slice(&message.value).unwrap();
            assert_eq!(&actual, expected, "case {} kind {kind}", case["name"]);
            assert_eq!(
                message.value,
                STANDARD.decode(record["value"].as_str().unwrap()).unwrap(),
                "bytes case {} kind {kind}",
                case["name"]
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 546);
    assert_eq!(fixture["ddl_types"].as_object().unwrap().len(), 256);
    for (kind, expected) in fixture["ddl_types"].as_object().unwrap() {
        assert_eq!(
            ddl_kind(kind.parse().unwrap()),
            expected.as_str().unwrap(),
            "DDL action {kind}"
        );
    }
}
#[tokio::test]
async fn native_projection_keeps_bootstrap_checksum_and_legacy_protocol_bindings() {
    let uri = "kafka://localhost/events?protocol=simple";
    let replica=crate::native_toml::replica("[integrity]\nintegrity-check-level='correctness'\ncorruption-handle-level='error'\n[sink]\nsend-bootstrap-interval-in-sec=5\nsend-bootstrap-in-msg-count=100\nsend-all-bootstrap-at-start=true\n").unwrap();
    let prepared = crate::replica_validation::prepare(
        &json!({"sink_uri":uri,"replica_config":replica}),
        |_| async { Ok(()) },
    )
    .await
    .unwrap();
    crate::native_create::runtime_guard(&prepared.replica, uri)
        .await
        .unwrap();
    let crate::mq::Spec::Kafka(spec) = crate::mq::Spec::native(uri, &prepared.replica).unwrap()
    else {
        panic!()
    };
    let cfg = spec.simple.as_ref().unwrap();
    assert_eq!(cfg.bootstrap_interval_secs, 5);
    assert_eq!(cfg.bootstrap_message_count, 100);
    assert!(cfg.bootstrap_at_start);
    assert!(!cfg.checksum);
    let saved = serde_json::to_value(&spec).unwrap();
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<crate::kafka::Spec>(saved.clone()).unwrap())
            .unwrap(),
        saved
    );
    let old = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
    assert!(serde_json::to_value(old).unwrap().get("simple").is_none());
}

pub(super) fn utc_oracle(test: &str) -> bool {
    const ENV: &str = "TICDC_RS_FIXED_SIMPLE_ORACLE_TEST";
    const CHILD: &str = "FIXED_SIMPLE_ORACLE_CHILD ";
    if std::env::var(ENV).as_deref() == Ok(test) {
        let actual = crate::sql_timestamp::server_zone().unwrap().name();
        assert_eq!(actual, "UTC");
        println!("{CHILD}{}", serde_json::json!({"test":test,"zone":actual}));
        return false;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--test-threads=1", "--show-output"])
        .env("TZ", "UTC")
        .env(ENV, test)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{test}: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
        "{stdout}"
    );
    let markers: Vec<_> = stdout
        .lines()
        .filter_map(|s| s.strip_prefix(CHILD))
        .collect();
    assert_eq!(markers.len(), 1, "{stdout}");
    let actual: serde_json::Value = serde_json::from_str(markers[0]).unwrap();
    assert_eq!(actual, serde_json::json!({"test":test,"zone":"UTC"}));
    println!(
        "FIXED_SIMPLE_ORACLE_CONTEXT {}",
        serde_json::json!({"test":test,"zone":"UTC","child_pid":pid})
    );
    true
}

#[test]
fn simple_start_ts_uri_overrides_toml_and_requires_json() {
    let replica = crate::native_toml::replica("[sink.simple]\ninclude-start-ts = true").unwrap();
    let mut config = Config::default();
    config.apply_replica(&replica).unwrap();
    assert_eq!(config.include_start_ts, Some(true));
    config.encoding_format = "avro".into();
    assert!(config.validate().is_err());
    let mut overridden = crate::kafka::Spec::parse(
        "kafka://broker/events?protocol=simple&simple-include-start-ts=false",
        Vec::new(),
    )
    .unwrap()
    .simple
    .unwrap();
    overridden.apply_replica(&replica).unwrap();
    assert_eq!(overridden.include_start_ts, Some(false));
}
