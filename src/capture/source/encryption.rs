//! Use the same leader discovery and cluster checks as the other PD requests.
use super::*;

impl Pd {
    pub(crate) async fn all_stores(
        &mut self,
        exclude_tombstone_stores: bool,
    ) -> Result<Vec<metapb::Store>> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let request = self
                .forward(pdpb::GetAllStoresRequest {
                    header: self.header(),
                    exclude_tombstone_stores,
                })
                .await?;
            let response = self.client.get_all_stores(request).await?.into_inner();
            ensure!(
                check(response.header)? == self.cluster_id,
                "PD stores cluster mismatch"
            );
            Ok(response.stores)
        })
        .await
        .context("PD stores request timed out")?
    }
}
