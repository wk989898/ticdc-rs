    use super::*;
    #[test]
    fn native_parse_escaping_and_argument_samples() {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/log-redaction-native.json"))
                .unwrap();
        for row in data["parse"].as_array().unwrap() {
            let actual = Mode::parse(row["input"].as_str().unwrap());
            assert_eq!(actual.is_ok(), row["valid"].as_bool().unwrap(), "{row}");
            match actual {
                Ok(mode) => assert_eq!(mode.map_or("", Mode::name), row["mode"].as_str().unwrap()),
                Err(error) => assert_eq!(error.to_string(), row["error"].as_str().unwrap()),
            }
        }
        for row in data["values"].as_array().unwrap() {
            let mode = Mode::parse(row["mode"].as_str().unwrap()).unwrap().unwrap();
            assert_eq!(
                mode.value(row["input"].as_str().unwrap()),
                row["output"].as_str().unwrap()
            );
        }
        for row in data["args"].as_array().unwrap() {
            let mode = Mode::parse(row["mode"].as_str().unwrap()).unwrap().unwrap();
            let values = [
                None,
                Some("-7"),
                Some("18446744073709551615"),
                Some("1.25"),
                Some("Password1!"),
                Some("[0 255 65]"),
                Some("‹inner›"),
            ];
            assert_eq!(
                mode.args(values.map(|v| v.map(Cow::Borrowed))),
                row["output"].as_str().unwrap()
            );
            assert_eq!(
                mode.args(std::iter::empty()),
                row["empty"].as_str().unwrap()
            );
        }
    }
    #[test]
    fn concurrent_transitions_never_weaken_redaction() {
        for initial in [Mode::Off, Mode::Marker, Mode::On] {
            for next in [Mode::Off, Mode::Marker, Mode::On] {
                let state = State(AtomicU8::new(initial as u8));
                assert_eq!(state.restrict(next).is_ok(), next >= initial);
                assert_eq!(state.current(), next.max(initial));
            }
        }
        let state = State(AtomicU8::new(0));
        let barrier = std::sync::Barrier::new(9);
        std::thread::scope(|scope| {
            for i in 0..8 {
                let (state, barrier) = (&state, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    let _ = state.restrict(if i % 2 == 0 { Mode::Marker } else { Mode::On });
                });
            }
            barrier.wait();
        });
        assert_eq!(state.current(), Mode::On);
        assert!(state.restrict(Mode::Off).is_err());
        assert!(state.restrict(Mode::Marker).is_err());
    }
