impl Writer {
#[cfg(test)]
    pub async fn open(root: &Path, initial: Option<Meta>, quota: u64) -> Result<Self> {
        Self::open_location(&Location::file(root)?, initial, quota).await
    }
}
