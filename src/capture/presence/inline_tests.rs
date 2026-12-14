impl ManifestStore {
#[cfg(test)]
    pub(crate) fn pending_test_store(channel: Channel) -> Self {
        Self {
            client: KvClient::new(channel),
            checks: vec![],
            etcd_cluster: 1,
            key: b"pending-manifest-test".to_vec(),
            revision: 0,
        }
    }
}
