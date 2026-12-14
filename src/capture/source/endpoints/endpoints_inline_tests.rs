impl Connections {
#[cfg(test)]
    pub(crate) fn unconnected_test(cluster: u64, url: &str) -> Self {
        Self {
            tls: Default::default(),
            cluster,
            members: Arc::new(Mutex::new(Members {
                urls: vec![url.into()],
                next: 0,
                connected: None,
            })),
        }
    }
}
