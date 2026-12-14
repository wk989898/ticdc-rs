impl Store {
#[cfg(test)]
    pub(crate) fn prewrite_count(&mut self) -> Result<usize> {
        let start = storage::key(Index::Prewrite, &[]);
        Ok(self
            .entries(start.clone()..storage::end(start), usize::MAX)?
            .len())
    }

    #[cfg(test)]
    pub(crate) fn fail_cleanup_after(&mut self, batches: usize) {
        self.cleanup_batches_until_failure = Some(batches);
    }

    #[cfg(test)]
    pub(crate) fn pending_count(&self) -> u64 {
        self.usage.rows
    }
}
