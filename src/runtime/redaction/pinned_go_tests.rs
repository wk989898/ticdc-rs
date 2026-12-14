    use super::*;
    #[test]
    fn pinned_go_parse_redact_mode_exact_original_cases() {
        for (input, wanted, fails) in [
            ("on", Some(Mode::On), false),
            ("ON", Some(Mode::On), false),
            ("off", Some(Mode::Off), false),
            ("OFF", Some(Mode::Off), false),
            ("marker", Some(Mode::Marker), false),
            ("MARKER", Some(Mode::Marker), false),
            ("true", Some(Mode::On), false),
            ("false", Some(Mode::Off), false),
            ("1", Some(Mode::On), false),
            ("0", Some(Mode::Off), false),
            ("", None, false),
            ("maker", None, true),
            ("MAKER", None, true),
            ("onnn", None, true),
            ("offf", None, true),
            ("invalid", None, true),
            ("xyz", None, true),
            ("marks", None, true),
            ("enabled", Some(Mode::On), false),
            ("enable", Some(Mode::On), false),
        ] {
            let result = Mode::parse(input);
            if fails {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("invalid redact mode"), "{input}: {error}");
                assert!(error.contains(input), "{input}: {error}");
            } else {
                assert_eq!(result.unwrap(), wanted, "{input}");
            }
        }
    }

    #[test]
    fn pinned_go_redact_value_exact_original_cases() {
        let value = "sensitive-data-123";
        assert_eq!(Mode::Off.value(value), value);
        assert_eq!(Mode::On.value(value), "?");
        assert_eq!(Mode::Marker.value(value), "‹sensitive-data-123›");
    }

    #[test]
    fn pinned_go_embedded_markers_in_args_exact_original_cases() {
        let args = ["normal", "has‹marker", "has›marker"];
        let result = Mode::Marker.args(args.into_iter().map(|value| Some(Cow::Borrowed(value))));
        assert!(result.contains("‹normal›"));
        assert!(result.contains("‹has‹‹marker›"));
        assert!(result.contains("‹has››marker›"));
    }

    #[test]
    fn pinned_go_redact_args_exact_original_cases() {
        let nil: Option<Vec<Option<Cow<'_, str>>>> = None;
        assert_eq!(Mode::Off.args(nil.into_iter().flatten()), "()");
        assert_eq!(Mode::Off.args(Vec::<Option<Cow<'_, str>>>::new()), "()");
        for (mode, expected) in [
            (Mode::Off, "(value1, 123, NULL, value2)"),
            (Mode::On, "(?, ?, NULL, ?)"),
            (Mode::Marker, "(‹value1›, ‹123›, NULL, ‹value2›)"),
        ] {
            let values = [
                Some(Cow::Borrowed("value1")),
                Some(Cow::Owned(123_i64.to_string())),
                None,
                Some(Cow::Borrowed("value2")),
            ];
            assert_eq!(mode.args(values), expected);
        }
    }

    #[test]
    fn pinned_go_embedded_marker_values_exact_original_cases() {
        for (input, expected) in [
            ("before‹after", "‹before‹‹after›"),
            ("before›after", "‹before››after›"),
            ("data‹secret›data", "‹data‹‹secret››data›"),
            ("‹", "‹‹‹›"),
            ("›", "‹›››"),
            ("a‹b‹c", "‹a‹‹b‹‹c›"),
            ("a›b›c", "‹a››b››c›"),
            ("‹›‹›", "‹‹‹››‹‹›››"),
            ("‹start", "‹‹‹start›"),
            ("end›", "‹end›››"),
        ] {
            assert_eq!(Mode::Marker.value(input), expected);
            assert_eq!(
                Mode::Marker.args([Some(Cow::Borrowed(input))]),
                format!("({expected})")
            );
        }
    }

    #[test]
    fn pinned_go_unicode_simple_uppercase_modes() {
        let fixture: serde_json::Value = serde_json::from_str(r#"{"mappings":[{"from":"ı","to":"I"},{"from":"ſ","to":"S"}],"cases":[{"input":"falſe","mode":"OFF","error":""},{"input":"diſable","mode":"OFF","error":""},{"input":"dıſabled","mode":"OFF","error":""},{"input":"oﬀ","mode":"","error":"invalid redact mode 'oﬀ': must be 'off', 'on', or 'marker'"},{"input":"OFF","mode":"OFF","error":""},{"input":"ON","mode":"ON","error":""},{"input":"marker","mode":"MARKER","error":""},{"input":"İn","mode":"","error":"invalid redact mode 'İn': must be 'off', 'on', or 'marker'"},{"input":"ſ","mode":"","error":"invalid redact mode 'ſ': must be 'off', 'on', or 'marker'"},{"input":"ı","mode":"","error":"invalid redact mode 'ı': must be 'off', 'on', or 'marker'"},{"input":"FALſE","mode":"OFF","error":""},{"input":"DıSABLE","mode":"OFF","error":""},{"input":"DIſABLE","mode":"OFF","error":""},{"input":"DıSABLED","mode":"OFF","error":""},{"input":"DIſABLED","mode":"OFF","error":""}]}"#).unwrap();
        assert_eq!(fixture["mappings"].as_array().unwrap().len(), 2);
        for row in fixture["cases"].as_array().unwrap() {
            let input = row["input"].as_str().unwrap();
            match Mode::parse(input) {
                Ok(mode) => {
                    assert_eq!(row["error"], "", "{row}");
                    assert_eq!(mode.map_or("", Mode::name), row["mode"], "{row}");
                }
                Err(error) => {
                    assert_eq!(row["mode"], "", "{row}");
                    assert_eq!(error.to_string(), row["error"], "{row}");
                }
            }
        }
    }
