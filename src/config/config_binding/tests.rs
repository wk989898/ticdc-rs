    #[test]
    fn redact_request_uses_native_string_and_null_binding() {
        for (input, expected) in [
            (br#"{}"#.as_slice(), ""),
            (br#"{"redact_info_log":null}"#.as_slice(), ""),
            (
                br#"{"REDACT_INFO_LOG":"on","redact_info_log":"marker"} {}"#.as_slice(),
                "marker",
            ),
        ] {
            assert_eq!(
                super::bind_redact(input).unwrap()["redact_info_log"],
                expected
            );
        }
        assert!(super::bind_redact(br#"{"redact_info_log":true}"#).is_err());
        assert!(super::bind_redact(br#"{"redact_info_log":1}"#).is_err());
        assert!(super::bind_redact(b"null").unwrap()["redact_info_log"].is_null());
    }

    use super::*;

    #[test]
    fn native_log_binding_preserves_defaults_null_case_and_duplicate_order() {
        for raw in [
            br#"{}"#.as_slice(),
            br#"{"log_level":null}"#,
            br#"{"unknown":true}"#,
        ] {
            assert_eq!(
                bind_log(raw).unwrap(),
                serde_json::json!({"log_level":"info"})
            );
        }
        assert_eq!(
            bind_log(br#"{"LOG_LEVEL":"warn","log_level":"debug"} {}"#).unwrap(),
            serde_json::json!({"log_level":"debug"})
        );
        assert_eq!(bind_log(b"null").unwrap(), Value::Null);
        for raw in [
            b"".as_slice(),
            b"[]",
            br#"{"log_level":1}"#,
            br#"{"log_level":true}"#,
            br#"{"log_level":{}}"#,
        ] {
            assert!(bind_log(raw).is_err());
        }
    }

    #[test]
    fn native_resume_binding_uses_zero_values_and_rejects_trailing_json() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/resume-binding-native.json"))
                .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 439);
        for case in cases.as_array().unwrap() {
            let raw: Vec<u8> = if let Some(h) = case["raw_hex"].as_str() {
                (0..h.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
                    .collect()
            } else {
                case["raw"].as_str().unwrap().as_bytes().to_vec()
            };
            let actual = bind_resume(&raw);
            if case["error"].is_string() {
                assert!(actual.is_err(), "{}: {actual:?}", case["raw"]);
            } else {
                assert_eq!(actual.unwrap(), case["bound"], "{}", case["raw"]);
            }
        }
    }

    #[test]
    fn native_v858_update_zero_value_binding_outcomes() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/update-binding-native.json"))
                .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 2555);
        for case in cases.as_array().unwrap() {
            let raw = case["raw"].as_str().unwrap();
            let bytes = match case["raw_hex"].as_str() {
                Some(hex) => (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
                None => raw.as_bytes().to_vec(),
            };
            let actual = bind_update(&bytes);
            assert_eq!(
                actual.is_ok(),
                case["stage"] == "valid",
                "{}: {actual:?}",
                case["name"]
            );
            if let Ok(value) = actual {
                assert_eq!(value, case["bound"], "{}", case["name"]);
            }
        }
    }

    #[test]
    fn native_v858_json_binding_outcomes() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/config-binding-native.json"))
                .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 2548);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let raw = case["raw"].as_str().unwrap();
            let bytes: Vec<u8> = match case["raw_hex"].as_str() {
                Some(hex) => (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
                None => raw.as_bytes().to_vec(),
            };
            let actual = bind(&bytes);
            let valid = case["stage"] == "valid";
            if actual.is_ok() != valid {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], actual
                ));
            } else if let Ok(value) = actual {
                let mut expected = contract().1.clone();
                for op in case["bound_delta"].as_array().unwrap() {
                    let path = op["path"].as_str().unwrap();
                    if path.is_empty() {
                        expected = op["value"].clone();
                        continue;
                    }
                    let (parent, name) = path.rsplit_once('/').unwrap();
                    let name = name.replace("~1", "/").replace("~0", "~");
                    let object = expected
                        .pointer_mut(parent)
                        .unwrap()
                        .as_object_mut()
                        .unwrap();
                    if op["op"] == "remove" {
                        object.remove(&name);
                    } else {
                        object.insert(name, op["value"].clone());
                    }
                }
                if value != expected {
                    failures.push(format!(
                        "{}: bound JSON mismatch\nactual={}\nnative={}",
                        case["name"], value, expected
                    ));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} binding mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(12)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native HTTP JSON binding outcomes",
            cases.as_array().unwrap().len()
        );
    }
