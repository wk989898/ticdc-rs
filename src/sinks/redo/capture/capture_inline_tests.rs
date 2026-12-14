#[cfg(test)]
#[test]
fn ddl_publication_cancellation_retains_its_lifecycle_signal() {
    assert!(io(Stopped.into()).is::<Stopped>());
    assert!(
        io(super::distributed::Retry("source layout changed".into()).into())
            .is::<super::distributed::Retry>()
    );
    let changed = anyhow::Error::new(crate::source::remote::Reconfigure("redo layout changed"))
        .context("unpublished redo prefix");
    assert!(io(changed).is::<crate::source::remote::Reconfigure>());
    assert!(io(anyhow::anyhow!("segment could not be persisted")).is::<ddl::Fatal>());
}
