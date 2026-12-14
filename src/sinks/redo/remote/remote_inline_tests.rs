impl Location {
#[cfg(test)]
    pub fn file(root: &Path) -> Result<Self> {
        Self::parse(
            reqwest::Url::from_directory_path(root)
                .map_err(|_| anyhow::anyhow!("redo path must be absolute"))?
                .as_str(),
        )
    }
}
