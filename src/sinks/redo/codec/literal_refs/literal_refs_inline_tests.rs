#[cfg(test)]
thread_local! {
    static RESTORED_LITERAL_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(super) fn restored_literal_bytes() -> usize {
    RESTORED_LITERAL_BYTES.with(|bytes| bytes.replace(0))
}
