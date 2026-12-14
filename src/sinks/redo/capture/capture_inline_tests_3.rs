#[cfg(test)]
#[test]
fn redo_io_context_fatal_error_keeps_the_operation_path_and_os_cause() {
    let error = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound))
        .context("publish staged redo segment /private/archive/unpublished.pending");
    let error = io(error);
    assert!(error.is::<ddl::Fatal>());
    let text = error.to_string();
    assert!(
        text.contains("publish staged redo segment /private/archive/unpublished.pending"),
        "{text}"
    );
    assert!(text.contains("entity not found"), "{text}");
}
