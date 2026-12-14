//! Test-only observation of actual production commands, including debug operands.
use super::{Arg, Command};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
static ACTIVE: AtomicBool = AtomicBool::new(false);
static COMMANDS: Mutex<Vec<Value>> = Mutex::new(Vec::new());
struct DebugEnabled;
impl log::Log for DebugEnabled {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, _: &log::Record<'_>) {}
    fn flush(&self) {}
}
static LOGGER: DebugEnabled = DebugEnabled;
pub(crate) fn initialize() {
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(log::LevelFilter::Debug);
}
pub(crate) fn begin() {
    COMMANDS.lock().unwrap().clear();
    ACTIVE.store(true, Ordering::Release);
}
pub(crate) fn finish() -> Vec<Value> {
    ACTIVE.store(false, Ordering::Release);
    std::mem::take(&mut *COMMANDS.lock().unwrap())
}
fn value(arg: &Arg) -> Value {
    match arg {
        Arg::Null => json!({"go_type":"<nil>","value":null}),
        Arg::Signed(v) => json!({"go_type":"int64","value":v}),
        Arg::Unsigned(v) => json!({"go_type":"uint64","value":v}),
        Arg::Text(v) => json!({"go_type":"string","value":v}),
        Arg::TextBytes(v) => json!({"go_type":"string","value":std::str::from_utf8(v).unwrap()}),
        other => panic!("unexpected native writer operand {other:?}"),
    }
}
pub(super) fn capture(command: &Command) {
    if ACTIVE.load(Ordering::Acquire) {
        COMMANDS
            .lock()
            .unwrap()
            .push(json!({"sql":command.template,"literal":command.literal,
            "arguments":command.args.iter().map(value).collect::<Vec<_>>()}));
    }
}
