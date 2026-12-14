impl Pd {
#[cfg(test)]
    pub(crate) fn metadata_visibility(&self) -> Arc<crate::metadata_visibility::Cache> {
        self.metadata_store.open()
    }
}
