#[cfg(test)]
impl Progress {
    fn covers(&self, record: &Record, phase: Phase) -> Result<bool> {
        let ext = record.row_identity()?;
        let key = ext
            .as_ref()
            .map(|e| e.row_key(record))
            .transpose()?
            .flatten();
        let covers = match (&self.span, key) {
            (Some(span), Some(key)) => span.contains(key),
            (None, None) => true,
            _ => false,
        };
        Ok(covers
            && match phase {
                Phase::Delete => self.deleted.max(self.done),
                Phase::Insert => self.done,
            } >= record.ts()?)
    }
}
