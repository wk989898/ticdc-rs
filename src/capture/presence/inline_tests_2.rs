impl Presence {
#[cfg(test)]
    pub(crate) async fn register(
        pd: &str,
        cdc_cluster: &str,
        address: &str,
        failed: watch::Sender<bool>,
    ) -> Result<Self> {
        Self::register_with(pd, cdc_cluster, address, failed, Default::default()).await
    }
    #[cfg(test)]
    pub(crate) async fn register_with(
        pd: &str,
        cdc_cluster: &str,
        address: &str,
        failed: watch::Sender<bool>,
        tls: crate::tls::Transport,
    ) -> Result<Self> {
        Self::register_with_ttl(pd, cdc_cluster, address, failed, tls, TTL).await
    }
}
