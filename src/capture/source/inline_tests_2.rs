impl Pd {
#[cfg(test)]
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, Default::default()).await
    }

    #[cfg(test)]
    pub(crate) fn offline_for_test() -> Self {
        const URL: &str = "http://127.0.0.1:1";
        let channel = tonic::transport::Endpoint::from_static(URL).connect_lazy();
        Self {
            tls: Default::default(),
            gc_client: gc::Client::new(channel.clone()),
            gc_legacy: false,
            client: PdClient::new(channel.clone()),
            keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient::new(channel.clone()),
            keyspace: None,
            cluster_id: 42,
            metadata_store: crate::metadata_visibility::Store::shared(42, channel),
            connections: endpoints::Connections::unconnected_test(42, URL),
            url: URL.into(),
            gc_scope: None,
            runtime_gc: false,
            gc_ttl: gc_compat::TTL,
            gc_cleaned: BTreeMap::new(),
            gc_metric_owner: None,
        }
    }
}
