/// Native sink admission opens a broker client before constructing its encoder.
/// This probe shares no SQL registry or durable delivery state with a worker.
#[cfg(test)]
pub(crate) async fn probe_native_metadata(
    uri: &str,
    replica: Option<&Value>,
    legacy_errors: bool,
) -> Result<()> {
    probe_native_metadata_at(uri, replica, legacy_errors, None).await
}
