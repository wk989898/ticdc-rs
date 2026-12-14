//! Fetch metadata from the ordered TiKV status addresses discovered through PD.
use super::metadata::{decode_encryption_meta, EncryptionMeta, Error};
use crate::{metapb, source::Pd, tls::Transport};
use anyhow::Result;
use std::time::Duration;

#[async_trait::async_trait]
pub trait StoreDiscovery: Send {
    async fn stores(&mut self) -> Result<Vec<metapb::Store>>;
}

#[async_trait::async_trait]
impl StoreDiscovery for Pd {
    async fn stores(&mut self) -> Result<Vec<metapb::Store>> {
        self.all_stores(true).await
    }
}

pub struct TiKvEncryptionHttpClient<D = Pd> {
    discovery: D,
    http: reqwest::Client,
    scheme: &'static str,
}

impl TiKvEncryptionHttpClient<Pd> {
    pub fn new(pd: Pd) -> Result<Self> {
        let tls = pd.tls.clone();
        Self::with_discovery(pd, &tls)
    }
}

pub fn build_status_url(scheme: &str, address: &str, keyspace_id: u32) -> String {
    let base = if address.contains("://") {
        address.trim_end_matches('/').to_owned()
    } else {
        format!("{scheme}://{address}")
    };
    format!("{base}/encryption/get-meta?keyspace_id={keyspace_id}")
}

impl<D: StoreDiscovery> TiKvEncryptionHttpClient<D> {
    fn with_discovery(discovery: D, tls: &Transport) -> Result<Self> {
        Ok(Self {
            discovery,
            http: tls.http().timeout(Duration::from_secs(5)).build()?,
            scheme: if tls.cli_tls_enabled() {
                "https"
            } else {
                "http"
            },
        })
    }

    pub async fn get_keyspace_encryption_meta(
        &mut self,
        keyspace_id: u32,
    ) -> Result<EncryptionMeta> {
        let stores = self.discovery.stores().await?;
        let mut last_error = None;
        for store in stores {
            if store.status_address.is_empty()
                || store.labels.iter().any(|label| {
                    label.key == "engine"
                        && matches!(label.value.as_str(), "tiflash" | "tiflash_compute")
                })
            {
                continue;
            }
            match self.from_store(&store.status_address, keyspace_id).await {
                Ok(meta) => return Ok(meta),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::MetaNotFound.into()))
    }

    async fn from_store(&self, address: &str, keyspace_id: u32) -> Result<EncryptionMeta> {
        let url = build_status_url(self.scheme, address, keyspace_id);
        let response = self.http.get(url).send().await?;
        let status = response.status();
        let body = response.bytes().await?;
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::MetaNotFound.into());
        }
        anyhow::ensure!(
            status.is_success(),
            "[{}] {}",
            status.as_u16(),
            String::from_utf8_lossy(&body)
        );
        let meta = decode_encryption_meta(&body).map_err(|error| {
            if error.native_code().is_some() {
                anyhow::Error::new(error)
            } else {
                anyhow::Error::new(error.clone())
                    .context(format!("protobuf decode failed: {error}"))
            }
        })?;
        if meta.keyspace_id != 0 && meta.keyspace_id != keyspace_id {
            log::warn!(
                "encryption meta keyspace ID mismatch: requested={keyspace_id} received={}",
                meta.keyspace_id
            );
        }
        Ok(meta)
    }
}

#[cfg(test)]
#[path = "client/tests.rs"]
mod tests;
