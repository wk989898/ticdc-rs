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
#[path = "redaction/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "redaction/pinned_go_tests.rs"]
mod pinned_go_tests;
