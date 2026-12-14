impl Selected {
#[cfg(test)]
    pub(super) fn named(name: &str) -> Self {
        Self {
            kind: crate::kernel::Kind::Nextgen,
            name: Some(name.into()),
            identity: None,
            pd: None,
        }
    }
}
