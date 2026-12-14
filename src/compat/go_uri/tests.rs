    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    #[test]
    fn native_go_uri_parse_and_query_outcomes() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/go-uri-native.json")).unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 1820);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let result = Uri::parse(case["uri"].as_str().unwrap());
            if result.is_ok() != (case["stage"] == "valid") {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], result
                ));
                continue;
            }
            let Ok(uri) = result else {
                continue;
            };
            let pairs:Vec<_> = uri.query.iter().map(|(key,values)| json!({"key":STANDARD.encode(key),"values":values.iter().map(|v| STANDARD.encode(v)).collect::<Vec<_>>()})).collect();
            let user = uri.user.as_ref().map(|u| json!({"username":STANDARD.encode(&u.username),"password":STANDARD.encode(u.password.as_deref().unwrap_or_default()),"password_set":u.password.is_some()}));
            let actual = json!({"scheme":uri.scheme,"opaque":uri.opaque,"host":STANDARD.encode(&uri.host),"path":STANDARD.encode(&uri.path),"fragment":STANDARD.encode(&uri.fragment),"raw_query":uri.raw_query,"force_query":uri.force_query,"omit_host":uri.omit_host,"user":user,"query":pairs});
            if actual != case["parsed"] {
                failures.push(format!(
                    "{}: parsed URI mismatch\nactual={}\nnative={}",
                    case["name"], actual, case["parsed"]
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "{} URI mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(10)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native Go URI parsing outcomes",
            cases.as_array().unwrap().len()
        );
    }
