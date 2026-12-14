//! Modern client-go c8df6cb58d57 transaction visibility loading. The etcd
//! compatibility source is chosen from authoritative keyspace GC/group config.
use super::{check, gc, pdpb, PdClient};
use crate::{etcdserverpb::kv_client::KvClient, keyspacepb::KeyspaceMeta};
use anyhow::{ensure, Context, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::OnceCell;
use tonic::transport::Channel;

pub(crate) struct Loader {
    cluster: u64,
    id: u32,
    gc: gc::Client,
    discovery: PdClient<Channel>,
    tls: crate::tls::Transport,
    key: Vec<u8>,
    group: Option<Vec<String>>,
    clients: OnceCell<Vec<KvClient<Channel>>>,
    unavailable: AtomicBool,
}

fn keyspace_level_gc(meta: &KeyspaceMeta) -> bool {
    match meta.config.get("gc_management_type") {
        Some(value) => value == "keyspace_level",
        None => meta
            .config
            .get("safe_point_version")
            .is_some_and(|v| v == "v2"),
    }
}

fn group_endpoints(meta: &KeyspaceMeta) -> Result<Option<Vec<String>>> {
    let Some(group) = meta.config.get("meta_service_group_id") else {
        return Ok(None);
    };
    ensure!(
        group.bytes().any(|b| b.is_ascii_alphabetic())
            && group
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid metadata service group ID"
    );
    ensure!(
        keyspace_level_gc(meta),
        "metadata service group requires keyspace-level GC"
    );
    let endpoints: Vec<String> = meta
        .config
        .get("meta_service_group_addrs")
        .context("metadata service group has no addresses")?
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    ensure!(
        !endpoints.is_empty(),
        "metadata service group has no addresses"
    );
    Ok(Some(endpoints))
}

impl Loader {
    pub(super) fn new(
        cluster: u64,
        meta: &KeyspaceMeta,
        gc: gc::Client,
        channel: Channel,
        tls: crate::tls::Transport,
    ) -> Result<Self> {
        let group = group_endpoints(meta)?;
        let key = if keyspace_level_gc(meta) {
            format!(
                "/keyspaces/tidb/{}/tidb/store/gcworker/saved_safe_point",
                meta.id
            )
            .into_bytes()
        } else {
            b"/tidb/store/gcworker/saved_safe_point".to_vec()
        };
        Ok(Self {
            cluster,
            id: meta.id,
            gc,
            discovery: PdClient::new(channel),
            tls,
            key,
            group,
            clients: OnceCell::new(),
            unavailable: AtomicBool::new(false),
        })
    }

    async fn endpoints(&self) -> Result<Vec<String>> {
        if let Some(group) = &self.group {
            return Ok(group.clone());
        }
        let response = self
            .discovery
            .clone()
            .get_members(pdpb::GetMembersRequest {
                header: Some(pdpb::RequestHeader {
                    cluster_id: self.cluster,
                }),
            })
            .await?
            .into_inner();
        ensure!(
            check(response.header)? == self.cluster,
            "metadata PD cluster mismatch"
        );
        let endpoints: Vec<_> = response
            .members
            .into_iter()
            .flat_map(|m| m.client_urls)
            .filter(|value| {
                reqwest::Url::parse(value).is_ok_and(|url| {
                    matches!(url.scheme(), "http" | "https") && url.host_str().is_some()
                })
            })
            .collect();
        ensure!(
            !endpoints.is_empty(),
            "PD members have no usable metadata service URL"
        );
        Ok(endpoints)
    }

    async fn clients(&self) -> Result<&Vec<KvClient<Channel>>> {
        self.clients
            .get_or_try_init(|| async {
                let mut clients = Vec::new();
                let mut error = None;
                for endpoint in self.endpoints().await? {
                    match self.tls.channel(&self.tls.uri(&endpoint, "")).await {
                        Ok(channel) => clients.push(
                            KvClient::new(channel).max_decoding_message_size(64 * 1024 * 1024),
                        ),
                        Err(failure) => error = Some(failure),
                    }
                }
                if clients.is_empty() {
                    return Err(
                        error.unwrap_or_else(|| anyhow::anyhow!("no metadata service endpoints"))
                    );
                }
                Ok(clients)
            })
            .await
    }

    pub(crate) async fn range(
        &self,
        logical: &[u8],
        prefix: bool,
    ) -> Result<crate::etcdserverpb::RangeResponse> {
        ensure!(logical.starts_with(b"/"), "metadata key must be absolute");
        // TiDB metadata is always namespaced, including unified-GC keyspaces.
        let namespace = format!("/keyspaces/tidb/{}", self.id).into_bytes();
        let mut key = namespace.clone();
        key.extend_from_slice(logical);
        let end = if prefix {
            crate::discovery::prefix_end(&key)
        } else {
            Vec::new()
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut failure = None;
            for mut client in self.clients().await?.iter().cloned() {
                match client
                    .range(crate::etcdserverpb::RangeRequest {
                        key: key.clone(),
                        range_end: end.clone(),
                        ..Default::default()
                    })
                    .await
                {
                    Ok(response) => {
                        let mut response = response.into_inner();
                        for row in &mut response.kvs {
                            ensure!(
                                if prefix {
                                    row.key.starts_with(&key)
                                } else {
                                    row.key == key
                                },
                                "metadata service returned a foreign keyspace or key"
                            );
                            row.key.drain(..namespace.len());
                        }
                        return Ok(response);
                    }
                    Err(error) => failure = Some(error),
                }
            }
            Err(failure.context("no metadata service clients")?.into())
        })
        .await
        .context("source metadata range timed out")?
    }

    async fn load_compatible(&self) -> Result<u64> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let clients = self.clients().await?;
            crate::metadata_visibility::load_saved_point(clients, &self.key).await
        })
        .await
        .context("metadata transaction safepoint compatibility load timed out")?
    }

    pub(crate) async fn load(&self) -> Result<u64> {
        if self.unavailable.load(Ordering::Acquire) {
            return self.load_compatible().await;
        }
        match self.gc.clone().state(self.cluster, self.id, false).await {
            Ok(state) => Ok(state.txn_safe_point),
            Err(error)
                if error
                    .downcast_ref::<tonic::Status>()
                    .is_some_and(|status| status.code() == tonic::Code::Unimplemented) =>
            {
                self.unavailable.store(true, Ordering::Release);
                self.load_compatible().await
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "visibility/tests.rs"]
mod tests;
