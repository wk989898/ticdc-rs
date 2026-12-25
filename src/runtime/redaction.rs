//! Native process-wide value redaction and monotonic runtime mode changes.
use anyhow::{bail, ensure, Result};
use std::{
    borrow::Cow,
    sync::atomic::{AtomicU8, Ordering},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Mode {
    #[default]
    Off = 0,
    Marker = 1,
    On = 2,
}
impl Mode {
    pub fn parse(input: &str) -> Result<Option<Self>> {
        // Go uses Unicode simple uppercase. Only dotless i and long s map
        // from non-ASCII code points into the ASCII mode keywords. Full
        // Unicode uppercase would also expand ligatures, unlike Go.
        let normalized: String = input
            .trim()
            .chars()
            .map(|c| match c {
                'ı' => 'I',
                'ſ' => 'S',
                _ => c.to_ascii_uppercase(),
            })
            .collect();
        Ok(Some(match normalized.as_str() {
            "" => return Ok(None),
            "OFF" | "FALSE" | "0" | "DISABLE" | "DISABLED" => Self::Off,
            "MARKER" | "MARK" => Self::Marker,
            "ON" | "TRUE" | "1" | "ENABLE" | "ENABLED" => Self::On,
            _ => bail!("invalid redact mode '{input}': must be 'off', 'on', or 'marker'"),
        }))
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Marker => "MARKER",
            Self::On => "ON",
        }
    }
    pub fn value(self, value: &str) -> Cow<'_, str> {
        match self {
            Self::Off => Cow::Borrowed(value),
            Self::On => Cow::Borrowed("?"),
            Self::Marker => {
                Cow::Owned(format!("‹{}›", value.replace('‹', "‹‹").replace('›', "››")))
            }
        }
    }
    pub fn args<'a>(self, values: impl IntoIterator<Item = Option<Cow<'a, str>>>) -> String {
        let mut result = String::from("(");
        for (index, value) in values.into_iter().enumerate() {
            if index != 0 {
                result.push_str(", ");
            }
            match value {
                None => result.push_str("NULL"),
                Some(value) => result.push_str(&self.value(&value)),
            }
        }
        result.push(')');
        result
    }
}
struct State(AtomicU8);
impl State {
    fn current(&self) -> Mode {
        match self.0.load(Ordering::Acquire) {
            0 => Mode::Off,
            1 => Mode::Marker,
            _ => Mode::On,
        }
    }
    fn restrict(&self, next: Mode) -> Result<Mode> {
        for _ in 0..10 {
            let previous = self.current();
            ensure!(next >= previous, "cannot transition from '{}' to '{}': only transitions to more restrictive modes are allowed (OFF→MARKER→ON)", previous.name(), next.name());
            if previous == next
                || self
                    .0
                    .compare_exchange(
                        previous as u8,
                        next as u8,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
            {
                return Ok(previous);
            }
        }
        bail!("failed to update redaction mode after 10 retries due to concurrent modifications")
    }
}
static STATE: State = State(AtomicU8::new(0));
pub(crate) fn initialize(mode: Mode) {
    STATE.0.store(mode as u8, Ordering::Release);
}
pub(crate) fn current() -> Mode {
    STATE.current()
}
pub(crate) fn restrict(mode: Mode) -> Result<Mode> {
    STATE.restrict(mode)
}

/// Preserve one structured record per line, as native zap string fields do.
pub(crate) fn log_text(value: &str) -> String {
    value
        .chars()
        .flat_map(|c| {
            if c.is_control() {
                c.escape_default().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_parse_escaping_and_argument_samples() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/log-redaction-native.json"
        ))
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
}

#[cfg(test)]
mod pinned_go_tests {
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
}
