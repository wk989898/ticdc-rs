    use super::*;

    #[test]
    fn full_native_cli_binding_and_projection_samples_match() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/cli-output-native.json")).unwrap();
        assert_eq!(cases.len(), 2988);
        let mut failed = Vec::new();
        let mut count = 0;
        for (index, case) in cases.iter().enumerate() {
            let raw = case["raw"].as_str().unwrap();
            let bytes = if let Some(hex) = case["raw_hex"].as_str() {
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect::<Vec<_>>()
            } else {
                raw.as_bytes().to_vec()
            };
            let actual = render(
                case["action"].as_str().unwrap(),
                &bytes,
                case["id"].as_str().unwrap_or(""),
                case["all"] == true,
            );
            let matches = if case["error"].is_string() {
                actual.is_err()
            } else {
                actual.as_ref().is_ok_and(|value| value == &case["bound"])
            };
            if !matches {
                count += 1;
                if failed.len() < 5 {
                    failed.push(format!(
                        "case {index}: {}: actual {} expected {}",
                        raw.chars().take(180).collect::<String>(),
                        format!("{actual:?}").chars().take(350).collect::<String>(),
                        case.get("bound")
                            .unwrap_or(&case["error"])
                            .to_string()
                            .chars()
                            .take(350)
                            .collect::<String>()
                    ));
                }
            }
        }
        assert_eq!(count, 0, "{}", failed.join("\n"));
    }
