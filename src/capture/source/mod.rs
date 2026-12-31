use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    cdcpb::{self, change_data_client::ChangeDataClient, event::Event},
    codec::Table,
    ddl::{Ddl, Fatal},
    metapb,
    pdpb::{self, pd_client::PdClient},
    pipeline::Pipeline,
};
use anyhow::{bail, ensure, Context, Result};
use prost::Message;
use sqlx::MySqlConnection;
use sqlx::Row as _;
use std::sync::{atomic::Ordering, Arc};
use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
#[cfg(test)]
use tonic::transport::Endpoint;

pub(crate) mod adaptive;
mod collector;
pub(crate) mod collector_batch;
mod keyspace;
pub(crate) use keyspace::{Identity as KeyspaceIdentity, LoadError as KeyspaceLoadError};
mod resume;
pub(crate) mod visibility;
pub(crate) use resume::Resume;
pub(crate) mod default_balance;
mod encryption;
pub(crate) mod endpoints;
mod gc;
pub(crate) mod gc_compat;
pub(crate) mod gc_ttl;
pub(crate) mod layout;
pub(crate) mod locks;
pub(crate) mod puller_options;
mod range;
mod region_retry;
pub(crate) mod regions;
pub(crate) mod remote;
mod scheduling;
pub(crate) mod span_split;
pub(crate) use range::Span;

/// Raw CDC subscriptions are bound to physical keys and old-value interests.
/// Names and column definitions are interpreted by the current catalog after
/// its DDL barrier; changing them does not invalidate a retained raw stream.
pub(crate) fn same_subscriptions(before: &[Table], after: &[Table]) -> bool {
    before.len() == after.len()
        && before.iter().zip(after).all(|(a, b)| {
            a.id == b.id
                && a.physical == b.physical
                && a.present() == b.present()
                && a.filtered_data == b.filtered_data
                && a.deferred_validation == b.deferred_validation
                && a.needs_old_value() == b.needs_old_value()
        })
}

#[derive(Clone)]
pub struct Pd {
    pub(crate) tls: crate::tls::Transport,
    client: PdClient<Channel>,
    keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient<Channel>,
    keyspace: Option<crate::keyspacepb::KeyspaceMeta>,
    gc_client: gc::Client,
    gc_legacy: bool,
    pub cluster_id: u64,
    metadata_store: Arc<crate::metadata_visibility::Store>,
    pub(crate) connections: endpoints::Connections,
    url: String,
    gc_scope: Option<crate::gc_scope::Scope>,
    gc_metric_owner: Option<(String, String)>,
    runtime_gc: bool,
    gc_ttl: i64,
    gc_cleaned: BTreeMap<String, (crate::gc_scope::Fence, tokio::time::Instant)>,
}

#[derive(Debug)]
pub(crate) struct BeforeGc(pub String);
impl std::fmt::Display for BeforeGc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for BeforeGc {}

fn check(header: Option<pdpb::ResponseHeader>) -> Result<u64> {
    let header = header.context("missing PD header")?;
    if let Some(error) = header.error {
        bail!("PD error: {error:?}");
    }
    Ok(header.cluster_id)
}

impl Pd {
    pub(crate) fn etcd_channel(&self) -> Channel {
        self.metadata_store.channel()
    }
    pub(crate) async fn named_keyspace(&self, name: &str) -> Result<Self> {
        let mut result = self.clone();
        result.load_keyspace(name).await?;
        Ok(result)
    }
    pub(crate) async fn http_url(&self, path: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&self.connections.verified_url().await?)?;
        url.set_path(path);
        url.set_query(None);
        Ok(url)
    }
    pub(crate) async fn label_metadata(&self) -> Result<()> {
        let endpoint = self
            .http_url("/pd/api/v1/config/region-label/rules")
            .await?;
        let response = self
            .tls
            .http()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()?
            .patch(endpoint)
            .header("Content-Type", "application/json")
            .body(include_str!("pd_metadata_labels.json"))
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "PD metadata label update returned {}",
            response.status()
        );
        Ok(())
    }

    pub(crate) async fn connect_with(url: &str, tls: crate::tls::Transport) -> Result<Self> {
        Self::connect_keyspace(url, tls, None).await
    }
    pub(crate) async fn connect_keyspace(
        url: &str,
        tls: crate::tls::Transport,
        keyspace: Option<&str>,
    ) -> Result<Self> {
        Self::connect_scoped(url, tls, keyspace, false).await
    }
    pub(crate) async fn connect_scoped(
        url: &str,
        tls: crate::tls::Transport,
        keyspace: Option<&str>,
        gc_legacy: bool,
    ) -> Result<Self> {
        let connections = endpoints::Connections::connect(url, tls.clone()).await?;
        let channel = connections.channel().await?;
        let client = PdClient::new(channel.clone());
        let cluster_id = connections.cluster();
        let metadata_store = crate::metadata_visibility::Store::shared(cluster_id, channel.clone());
        let mut result = Self {
            client,
            gc_client: gc::Client::new(channel.clone()),
            gc_legacy,
            keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient::new(channel),
            keyspace: None,
            cluster_id,
            metadata_store,
            connections,
            tls,
            url: url.to_owned(),
            gc_scope: None,
            gc_metric_owner: None,
            runtime_gc: false,
            gc_ttl: gc_compat::TTL,
            gc_cleaned: BTreeMap::new(),
        };
        if let Some(name) = keyspace {
            result.load_keyspace(name).await?;
        }
        Ok(result)
    }

    pub(crate) fn with_gc_ttl(mut self, ttl: i64) -> Self {
        self.gc_ttl = ttl;
        self
    }

    pub(crate) fn with_gc_scope(
        mut self,
        authority: Option<&crate::presence::Authority>,
        revision: Option<u64>,
    ) -> Result<Self> {
        self.gc_scope = authority
            .map(|authority| crate::gc_scope::Scope::new(authority, revision))
            .transpose()?;
        Ok(self)
    }

    /// Runtime checkpoint loss is terminal; admission validates a requested
    /// point and reports StartTsBeforeGC instead. Both phases use GC fencing.
    pub(crate) fn for_runtime(mut self) -> Self {
        self.runtime_gc = true;
        self
    }

    pub(crate) async fn open_metadata_visibility(
        &self,
    ) -> Result<Arc<crate::metadata_visibility::Cache>> {
        self.metadata_store.open_initialized().await
    }

    pub(crate) async fn metadata_range(
        &self,
        key: &[u8],
        prefix: bool,
    ) -> Result<crate::etcdserverpb::RangeResponse> {
        self.metadata_store.range(key, prefix).await
    }
    fn header(&self) -> Option<pdpb::RequestHeader> {
        Some(pdpb::RequestHeader {
            cluster_id: self.cluster_id,
        })
    }

    async fn forward<T>(&mut self, message: T) -> Result<tonic::Request<T>> {
        let members = self
            .client
            .get_members(pdpb::GetMembersRequest {
                header: self.header(),
            })
            .await?
            .into_inner();
        ensure!(
            check(members.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        let leader = members.leader.context("PD has no leader")?;
        let leader = leader
            .client_urls
            .first()
            .context("PD leader has no client URL")?;
        // Preserve the configured endpoint and its proxy path. PD forwards the
        // request to this freshly discovered leader, including GC mutations.
        let mut request = tonic::Request::new(message);
        request
            .metadata_mut()
            .insert("pd-forwarded-host", leader.parse()?);
        Ok(request)
    }

    /// Allocate one global timestamp from PD, with the same physical/logical
    /// split as PD's GetTS API. A per-request stream needs no background task.
    pub async fn tso(&mut self) -> Result<(i64, i64)> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let request = pdpb::TsoRequest {
                header: self.header(),
                count: 1,
                dc_location: "global".into(),
            };
            let (sender, requests) = mpsc::channel(1);
            sender.try_send(request)?;
            // Followers forward TSO asynchronously; closing the request side
            // before the response can make PD end the RPC without sending it.
            let request = self.forward(ReceiverStream::new(requests)).await?;
            let mut stream = self.client.tso(request).await?.into_inner();
            let response = stream.message().await?.context("PD closed TSO stream")?;
            drop(sender);
            ensure!(
                check(response.header)? == self.cluster_id,
                "PD TSO cluster mismatch"
            );
            ensure!(response.count == 1, "PD TSO returned an unexpected count");
            let ts = response
                .timestamp
                .context("PD TSO response has no timestamp")?;
            ensure!(
                ts.physical > 0 && (0..(1 << 18)).contains(&ts.logical),
                "invalid PD timestamp"
            );
            Ok((ts.physical, ts.logical))
        })
        .await
        .context("PD TSO request timed out")?
    }

    pub(crate) async fn safe_point(&mut self) -> Result<u64> {
        if let Some(id) = self.codec().id() {
            if self.gc_legacy {
                return self
                    .gc_client
                    .legacy(self.cluster_id, id, "_reserved_get_min_ssp", 1, 0)
                    .await;
            }
            return Ok(self
                .gc_client
                .state(self.cluster_id, id, false)
                .await?
                .txn_safe_point);
        }
        let request = self
            .forward(pdpb::GetGcSafePointRequest {
                header: self.header(),
            })
            .await?;
        let response = self.client.get_gc_safe_point(request).await?.into_inner();
        ensure!(
            check(response.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        Ok(response.safe_point)
    }

    pub(crate) async fn locate(
        &mut self,
        encoded_key: Vec<u8>,
    ) -> Result<(crate::metapb::Region, crate::metapb::Peer, String)> {
        let request = self
            .forward(pdpb::GetRegionRequest {
                header: self.header(),
                region_key: encoded_key.clone(),
            })
            .await?;
        let response = self.client.get_region(request).await?.into_inner();
        ensure!(
            check(response.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        let region = response.region.context("PD region not found")?;
        ensure!(
            region.start_key <= encoded_key
                && (region.end_key.is_empty() || encoded_key < region.end_key),
            "PD returned a non-covering region"
        );
        let peer = response.leader.context("region has no leader")?;
        let request = self
            .forward(pdpb::GetStoreRequest {
                header: self.header(),
                store_id: peer.store_id,
            })
            .await?;
        let store = self.client.get_store(request).await?.into_inner();
        ensure!(
            check(store.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        Ok((
            region,
            peer,
            store.store.context("PD store not found")?.address,
        ))
    }

    pub(crate) async fn region_id(
        &mut self,
        id: u64,
    ) -> Result<(crate::metapb::Region, crate::metapb::Peer, String)> {
        let request = self
            .forward(pdpb::GetRegionByIdRequest {
                header: self.header(),
                region_id: id,
            })
            .await?;
        let response = self.client.get_region_by_id(request).await?.into_inner();
        ensure!(
            check(response.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        let region = response.region.context("PD region not found")?;
        ensure!(region.id == id, "PD returned another region");
        let peer = response.leader.context("region has no leader")?;
        let request = self
            .forward(pdpb::GetStoreRequest {
                header: self.header(),
                store_id: peer.store_id,
            })
            .await?;
        let response = self.client.get_store(request).await?.into_inner();
        ensure!(
            check(response.header)? == self.cluster_id,
            "PD cluster mismatch"
        );
        Ok((
            region,
            peer,
            response.store.context("PD store not found")?.address,
        ))
    }

    pub async fn protect(&mut self, feed: &str, checkpoint: u64) -> Result<()> {
        let owner = self
            .gc_metric_owner
            .as_ref()
            .filter(|(service, _)| service == feed)
            .map(|(_, owner)| owner.clone());
        self.protect_for_changefeed(feed, checkpoint, owner.as_deref().unwrap_or(feed))
            .await
    }

    pub(crate) fn attribute_gc_metrics(&mut self, service: String, owner: String) {
        self.gc_metric_owner = Some((service, owner));
    }

    pub(crate) async fn protect_for_changefeed(
        &mut self,
        feed: &str,
        checkpoint: u64,
        owner: &str,
    ) -> Result<()> {
        let service = self.gc_service(feed);
        let ttl = self.gc_ttl.min(3600);
        let renewal = crate::ticdc_metrics::gc::Renewal::new(
            owner,
            self.keyspace_identity().as_ref(),
            &service,
            ttl,
        );
        let result = self.protect_service(feed, checkpoint, &service, ttl).await;
        if let Some(renewal) = renewal {
            renewal.finish(result.is_ok().then(|| checkpoint.saturating_sub(1)));
        }
        result
    }

    fn gc_service(&self, feed: &str) -> String {
        let scoped_feed = self.gc_feed(feed);
        self.gc_scope.as_ref().map_or_else(
            || format!("ticdc-rs:{scoped_feed}"),
            |scope| scope.fence.service(&scoped_feed),
        )
    }

    async fn protect_service(
        &mut self,
        feed: &str,
        checkpoint: u64,
        service: &str,
        ttl: i64,
    ) -> Result<()> {
        if let Some(scope) = &self.gc_scope {
            scope.authority.check().await?;
        }
        // Register first, then validate the actual transaction read floor.
        // A modern SetGCBarrier rejects an already lost point. Re-read its
        // floor to preserve admission/runtime error types without disguising
        // transport errors as data loss.
        let mut min_safe_point = match self
            .service_point(service, ttl, checkpoint.saturating_sub(1))
            .await
        {
            Ok(point) => point,
            Err(error) => {
                if self.codec().id().is_some() {
                    if let Ok(point) = self.safe_point().await {
                        self.check_gc(
                            checkpoint,
                            point,
                            "checkpoint is older than the PD transaction safepoint",
                        )?;
                    }
                }
                return Err(error);
            }
        };
        // The native GC-manager injection replaces the observed service result,
        // after the real RPC. Creation/resume admission uses a separate lease.
        if self.runtime_gc {
            if let Some(value) =
                crate::failpoints::value("ticdc-rs/gc/InjectActualGCSafePoint").await
            {
                min_safe_point = value
                    .as_u64()
                    .context("GC safepoint failpoint requires a nonnegative integer")?;
            }
        }
        self.check_gc(
            checkpoint,
            min_safe_point,
            "checkpoint is older than the PD service GC safepoint",
        )?;
        let actual = self.safe_point().await?;
        self.check_gc(
            checkpoint,
            actual,
            "checkpoint has been garbage collected; a new snapshot/feed is required",
        )?;
        if let Some(scope) = &self.gc_scope {
            let fence = scope.fence;
            let due = self.gc_cleaned.get(feed).is_none_or(|(previous, at)| {
                *previous != fence || at.elapsed() >= Duration::from_secs(60)
            });
            if due {
                // Register and validate the new point before retiring older
                // ones. A failed cleanup only retains extra GC protection.
                match self.retire(feed, false, true).await {
                    Ok(()) => {
                        self.gc_cleaned
                            .insert(feed.to_owned(), (fence, tokio::time::Instant::now()));
                    }
                    Err(error) => log::warn!("retire superseded GC service for {feed}: {error:#}"),
                }
            }
        }
        Ok(())
    }

    fn check_gc(&self, checkpoint: u64, floor: u64, message: &str) -> Result<()> {
        if floor >= checkpoint {
            return Err(if self.runtime_gc {
                crate::catalog::SnapshotLostByGc::new(checkpoint, floor).into()
            } else {
                BeforeGc(message.into()).into()
            });
        }
        Ok(())
    }

    pub async fn release(&mut self, feed: &str) -> Result<()> {
        if self.gc_scope.is_some() {
            return self.retire(feed, true, true).await;
        }
        self.delete_service(&self.gc_service(feed)).await
    }

    pub(crate) async fn release_prefix(&mut self, prefix: &str) -> Result<()> {
        ensure!(
            self.gc_scope.is_some(),
            "GC prefix cleanup requires an owner"
        );
        self.retire(prefix, true, false).await
    }

    async fn retire(&mut self, feed: &str, equal: bool, exact: bool) -> Result<()> {
        let scope = self
            .gc_scope
            .as_ref()
            .context("missing managed GC scope")?
            .clone();
        scope.authority.check().await?;
        let prefixes = if exact {
            crate::gc_scope::temporary_prefixes(feed)
        } else {
            vec![]
        };
        let points = self.service_points().await?;
        for point in points {
            let Some((other, fence)) = crate::gc_scope::Fence::parse(&point) else {
                // Legacy, unscoped IDs have no safe ownership boundary. They
                // expire by TTL; never risk deleting a live legacy writer.
                continue;
            };
            let other = if let Some(id) = self.codec().id() {
                let prefix = format!("keyspace:{id}:");
                let Some(other) = other.strip_prefix(&prefix) else {
                    continue;
                };
                other
            } else {
                if other.starts_with("keyspace:") {
                    continue;
                }
                other
            };
            let selected = if exact {
                (other == feed && scope.fence.includes(fence, equal))
                    || (prefixes.iter().any(|p| other.starts_with(p))
                        && scope.fence.includes(fence, true))
            } else {
                other.starts_with(feed) && scope.fence.includes(fence, equal)
            };
            if selected {
                scope.authority.check().await?;
                self.delete_service(&point).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn delete_service(&mut self, service: &str) -> Result<()> {
        self.service_point(service, 0, 0).await?;
        crate::ticdc_metrics::gc::release(service);
        Ok(())
    }

    async fn regions(&mut self, tables: &[&Table]) -> Result<Vec<Subscription>> {
        let spans = tables
            .iter()
            .flat_map(|table| table.spans())
            .collect::<Vec<_>>();
        self.regions_for_spans(&spans).await
    }

    async fn regions_for_spans(
        &mut self,
        spans: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<Subscription>> {
        let started = tokio::time::Instant::now();
        let mut regions: BTreeMap<u64, Subscription> = BTreeMap::new();
        // Independent spans share the PD channel, with bounded RPC concurrency.
        for batch in spans.chunks(16) {
            let mut lookups = JoinSet::new();
            for (start, end) in batch {
                let mut pd = self.clone();
                let (start, end) = (start.clone(), end.clone());
                lookups.spawn(async move { pd.regions_for_span(start, end).await });
            }
            while let Some(result) = lookups.join_next().await {
                for found in result.context("PD span lookup task failed")?? {
                    if let Some(previous) = regions.get_mut(&found.region.id) {
                        ensure!(
                            previous.region == found.region && previous.address == found.address,
                            "PD region changed during range lookup"
                        );
                        previous.start = previous.start.clone().min(found.start);
                        previous.end = previous.end.clone().max(found.end);
                    } else {
                        regions.insert(found.region.id, found);
                    }
                }
            }
        }
        ensure!(!regions.is_empty(), "no regions found");
        let mut ranges = regions.values().collect::<Vec<_>>();
        ranges.sort_unstable_by(|a, b| a.start.cmp(&b.start));
        ensure!(
            ranges.windows(2).all(|pair| pair[0].end <= pair[1].start),
            "PD returned overlapping regions during range lookup"
        );
        log::debug!(
            "PD subscription ranges spans={} regions={} elapsed_ms={}",
            spans.len(),
            regions.len(),
            started.elapsed().as_millis()
        );
        Ok(regions.into_values().collect())
    }

    async fn regions_for_span(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<Vec<Subscription>> {
        let codec = self.codec();
        let (wire_start, wire_end) = codec.encode_comparable_range(&start, &end)?;
        let mut regions = self.wire_regions_for_span(wire_start, wire_end).await?;
        if codec.id().is_some() {
            for subscription in &mut regions {
                subscription.start = codec.decode_comparable_key(&subscription.start)?;
                subscription.end = codec.decode_comparable_key(&subscription.end)?;
                let (start, end) = codec.decode_comparable_bounds(
                    &subscription.region.start_key,
                    &subscription.region.end_key,
                )?;
                subscription.region.start_key = start;
                subscription.region.end_key = end;
            }
        }
        Ok(regions)
    }

    async fn wire_regions_for_span(
        &mut self,
        span_start: Vec<u8>,
        span_end: Vec<u8>,
    ) -> Result<Vec<Subscription>> {
        let mut result = Vec::new();
        let mut key = span_start.clone();
        while key.as_slice() < span_end.as_slice() {
            let request = self
                .forward(pdpb::GetRegionRequest {
                    header: self.header(),
                    region_key: key.clone(),
                })
                .await?;
            let r = self.client.get_region(request).await?.into_inner();
            ensure!(check(r.header)? == self.cluster_id, "PD cluster mismatch");
            let region = r.region.context("PD region not found")?;
            ensure!(
                region.start_key <= key && (region.end_key.is_empty() || region.end_key > key),
                "PD returned a non-covering region"
            );
            let leader = r.leader.context("region has no leader")?;
            let request = self
                .forward(pdpb::GetStoreRequest {
                    header: self.header(),
                    store_id: leader.store_id,
                })
                .await?;
            let store = self.client.get_store(request).await?.into_inner();
            ensure!(
                check(store.header)? == self.cluster_id,
                "PD cluster mismatch"
            );
            let address = store.store.context("store not found")?.address;
            ensure!(!address.is_empty(), "store has no address");
            key = if region.end_key.is_empty() {
                span_end.clone()
            } else {
                region.end_key.clone()
            };
            let start = span_start.clone().max(region.start_key.clone());
            let end = if region.end_key.is_empty() {
                span_end.clone()
            } else {
                span_end.clone().min(region.end_key.clone())
            };
            result.push(Subscription {
                store_id: leader.store_id,
                region,
                address,
                start,
                end,
            });
        }
        Ok(result)
    }
}

#[cfg(test)]
impl Pd {
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, Default::default()).await
    }

    pub(crate) fn offline_for_test() -> Self {
        const URL: &str = "http://127.0.0.1:1";
        let channel = tonic::transport::Endpoint::from_static(URL).connect_lazy();
        Self {
            tls: Default::default(),
            gc_client: gc::Client::new(channel.clone()),
            gc_legacy: false,
            client: PdClient::new(channel.clone()),
            keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient::new(
                channel.clone(),
            ),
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

    pub(crate) fn metadata_visibility(&self) -> Arc<crate::metadata_visibility::Cache> {
        self.metadata_store.open()
    }
}

#[derive(Clone, Debug)]
struct Subscription {
    region: metapb::Region,
    store_id: u64,
    address: String,
    start: Vec<u8>,
    end: Vec<u8>,
}

struct Charge {
    _permit: OwnedSemaphorePermit,
    bytes: u64,
    stats: Arc<crate::sorter::Stats>,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.stats
            .queued_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
struct Received {
    interval: Option<crate::sorter::Interval>,
    message: cdcpb::ChangeDataEvent,
    _charge: Charge,
    _batch_charges: Vec<Charge>,
    delivery: Option<collector::Delivery>,
}
impl Received {
    fn batch_class(&self) -> collector_batch::Class {
        collector_batch::Class {
            group: 1,
            batchable: !self.message.events.is_empty()
                && self.message.events.iter().all(|event| {
                    matches!(
                        &event.event,
                        Some(Event::Entries(_)) | Some(Event::ResolvedTs(_))
                    )
                }),
        }
    }
}
#[derive(Clone)]
struct Flow {
    readers: Option<remote::local::Registry>,
    scheduling: scheduling::Admission,
    collector: Option<collector::Controller>,
    limit: Arc<Semaphore>,
    bytes: u32,
    stats: Arc<crate::sorter::Stats>,
    // Raw puller area feedback is shared by every store in this input queue.
    // A paused area waits for this many free permits before admitting again.
    raw_pause: Arc<tokio::sync::Mutex<Option<u32>>>,
}
fn raw_area_feedback(paused: bool, pending: u64, budget: u32) -> (bool, bool) {
    let ratio = pending as f64 / f64::from(budget);
    (!paused && ratio >= 0.8, paused && ratio < 0.5)
}
impl Flow {
    async fn raw_charge(
        &self,
        bytes: u64,
        force_pause: impl std::future::Future<Output = bool>,
    ) -> Result<Charge> {
        // Admission is serialized while an area is paused. The consumer only
        // drops Charge permits, so it remains free to drain the queue.
        let mut paused = self.raw_pause.lock().await;
        if let Some(resume) = *paused {
            let permit = self.limit.clone().acquire_many_owned(resume).await?;
            drop(permit);
            *paused = None;
            log::info!("subscription client resume push region event");
        }
        let permit = self
            .limit
            .clone()
            .acquire_many_owned(bytes.min(u64::from(self.bytes)).max(1) as u32)
            .await?;
        let current = self.stats.queued_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.stats
            .peak_queued_bytes
            .fetch_max(current, Ordering::Relaxed);
        // Own the charge before evaluating an asynchronous failpoint, so
        // cancellation restores both accounting and permits.
        let charge = Charge {
            _permit: permit,
            bytes,
            stats: self.stats.clone(),
        };
        let forced = force_pause.await;
        let free = self.limit.available_permits() as u32;
        if forced || raw_area_feedback(false, u64::from(self.bytes - free), self.bytes).0 {
            // Native resumes strictly below 50%. An injected low-load pause
            // additionally waits for a real decrease, just like decPendingSize.
            *paused = Some((self.bytes / 2 + 1).max(if forced { free + 1 } else { 0 }));
            if forced {
                log::warn!("inject PauseArea");
            }
            log::info!("subscription client pause push region event");
        }
        Ok(charge)
    }
}
#[derive(Debug)]
struct StoreRequest {
    request: cdcpb::ChangeDataRequest,
    _queued: OwnedSemaphorePermit,
}
impl From<StoreRequest> for cdcpb::ChangeDataRequest {
    fn from(queued: StoreRequest) -> Self {
        queued.request
    }
}
struct Requests<T> {
    receiver: Option<mpsc::Receiver<T>>,
    cancelled: tokio::sync::oneshot::Receiver<()>,
}
impl<T: Into<cdcpb::ChangeDataRequest> + Unpin> tokio_stream::Stream for Requests<T> {
    type Item = cdcpb::ChangeDataRequest;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.receiver.is_none() {
            return std::task::Poll::Ready(None);
        }
        if std::future::Future::poll(std::pin::Pin::new(&mut this.cancelled), cx).is_ready() {
            // The HTTP body can remain allocated after cancellation. Return
            // shared store slots now, before another feed rebuilds its stream.
            this.receiver.take();
            return std::task::Poll::Ready(None);
        }
        match &mut this.receiver {
            Some(receiver) => receiver.poll_recv(cx).map(|value| value.map(Into::into)),
            None => std::task::Poll::Ready(None),
        }
    }
}
async fn receive<T: Into<cdcpb::ChangeDataRequest> + Send + Unpin + 'static>(
    address: String,
    requests: mpsc::Receiver<T>,
    sender: mpsc::Sender<Result<Received>>,
    flow: Flow,
    tls: crate::tls::Transport,
) -> Result<()> {
    receive_with_reconnect(address, requests, sender, flow, tls, async {
        crate::failpoints::active("ticdc-rs/capture/InjectForceReconnect")
            .await
            .then(|| tokio::time::sleep(Duration::from_secs(10)))
    })
    .await
}
async fn receive_with_reconnect<T, F>(
    address: String,
    requests: mpsc::Receiver<T>,
    sender: mpsc::Sender<Result<Received>>,
    flow: Flow,
    tls: crate::tls::Transport,
    prepare_reconnect: impl std::future::Future<Output = Option<F>>,
) -> Result<()>
where
    T: Into<cdcpb::ChangeDataRequest> + Send + Unpin + 'static,
    F: std::future::Future<Output = ()>,
{
    let endpoint = tls
        .grpc_endpoint(&tls.uri(&address, ""))?
        .connect_timeout(Duration::from_secs(5))
        .initial_stream_window_size((1 << 16) - 1)
        .initial_connection_window_size(1 << 23)
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_timeout(Duration::from_secs(3))
        .keep_alive_while_idle(true);
    let channel = tls.connect_endpoint(endpoint).await?;
    // Match the reference logpuller transport and negotiate request-scoped
    // resolved timestamps so delayed frames cannot affect a replacement feed.
    let mut client = ChangeDataClient::new(channel).max_decoding_message_size(1 << 28);
    // The HTTP/2 request body can outlive the response reader. End it explicitly
    // on every exit, including task cancellation while queue admission blocks.
    let (close, cancelled) = tokio::sync::oneshot::channel();
    let mut request = tonic::Request::new(Requests {
        receiver: Some(requests),
        cancelled,
    });
    request
        .metadata_mut()
        .insert("features", "stream-multiplexing".parse()?);
    let mut stream = client.event_feed_v2(request).await?.into_inner();
    log::debug!("TiKV CDC stream connected to {address}");
    let trigger = prepare_reconnect.await;
    let reconnect = async {
        match trigger {
            Some(trigger) => trigger.await,
            None => std::future::pending::<()>().await,
        }
    };
    let receive = async {
        loop {
            let message = tokio::time::timeout(Duration::from_secs(30), stream.message())
                .await??
                .context("TiKV CDC stream closed")?;
            crate::ticdc_metrics::pull_frame(&message);
            let bytes = message.encoded_len() as u64
                + message
                    .events
                    .iter()
                    .map(|e| {
                        std::mem::size_of_val(e) as u64
                            + match &e.event {
                                Some(Event::Entries(entries)) => {
                                    entries.entries.len() as u64
                                        * std::mem::size_of::<cdcpb::event::Row>() as u64
                                }
                                _ => 0,
                            }
                    })
                    .sum::<u64>();
            // One decoded frame per store can wait outside the queue budget. A
            // frame larger than the budget acquires it exclusively to make progress.
            let charge = tokio::select! {
                _ = sender.closed() => return Ok(()),
                charge = flow.raw_charge(bytes, async {
                    crate::failpoints::active("ticdc-rs/collector/PauseArea").await
                }) => charge?,
            };
            let received = Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message,
                _charge: charge,
            };
            crate::failpoints::admitted().await;
            if sender.send(Ok(received)).await.is_err() {
                return Ok(());
            }
        }
    };
    let result = tokio::select! {
        result = receive => result,
        _ = reconnect => {
            log::info!("inject force reconnect: store={address}");
            bail!("inject force reconnect");
        },
    };
    let _ = close.send(());
    result
}

pub async fn replicate(
    pd: &mut Pd,
    table: &mut Table,
    jobs: &Table,
    feed: &str,
    mut checkpoint: u64,
    down: &mut MySqlConnection,
    control: &mut crate::worker::Control,
) -> Result<()> {
    let pending = sqlx::query("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
        .bind(feed)
        .fetch_optional(&mut *down)
        .await?;
    if let Some(pending) = pending {
        let ts = pending.try_get("ts")?;
        ensure!(control.frontier(ts) == ts, "pending DDL exceeds target_ts");
        let job: String = pending.try_get("job_json")?;
        let job: serde_json::Value = serde_json::from_str(&job)?;
        if job["ticdc_rs_native_history"] == true {
            control.recovery.historical_intents.insert(ts);
        }
        *table = Ddl::from_job(job, ts, table)?
            .apply(down, feed, checkpoint, table, control, pd, None)
            .await?;
        checkpoint = ts;
    }
    control.recovery.prune(checkpoint);
    if control.mq.is_none()
        && !control.checkpoint_override
        && !table.deferred_validation
        && !control.event_filter.can_ignore_ddl(table)
        && !control.recovery.deferred(table, checkpoint)
    {
        crate::ddl::validate(down, table)
            .await
            .map_err(|e| Fatal(format!("downstream schema differs from checkpoint: {e:#}")))?;
    }
    let tables = if table.present() {
        vec![&*table, jobs]
    } else {
        vec![jobs]
    };
    let mut database_names = crate::database_names::Names::at(pd.clone(), checkpoint).await?;
    let mut puller = Puller::connect(
        pd,
        &tables,
        checkpoint,
        control.mq.is_some()
            || control.ordered_transactions
            || table.needs_old_value()
            || (control.integrity.enabled() || !control.event_filter.spec.is_default()),
        feed,
        control,
    )
    .await?;
    loop {
        // next() yields an idle frontier, so lease renewal never cancels a
        // received CDC frame partway through its sorter transaction.
        control.publish_checkpoint(puller.pipeline.checkpoint);
        if let Some(state) = control.standalone.as_mut() {
            let ts = puller.pipeline.checkpoint;
            state
                .persist(ts, control.target_ts != 0 && ts >= control.target_ts)
                .await?;
        }
        control.check_finished(puller.pipeline.checkpoint)?;
        control
            .maintain(pd, feed, puller.pipeline.checkpoint)
            .await?;
        let Some(resolved) = puller.next(control).await? else {
            return Ok(());
        };
        if resolved == puller.pipeline.checkpoint {
            continue;
        }
        while let Some(ts) = puller.pipeline.store.first(resolved).await? {
            let end = crate::sql_compaction::batch_end(
                &[table],
                ts,
                resolved,
                &mut puller.pipeline.store,
            )
            .await?;
            if end > ts {
                crate::delivery::flush(down, table, end, &mut puller.pipeline, control, pd, jobs)
                    .await?;
                puller.pipeline.acknowledge(end).await?;
                continue;
            }
            let mut after = Vec::new();
            let mut change = None;
            loop {
                let rows = puller
                    .pipeline
                    .store
                    .batch(ts, &after, Some(&jobs.prefix))
                    .await?;
                if rows.is_empty() {
                    break;
                }
                after = rows.last().unwrap().key.clone();
                for row in rows {
                    let Some(job) = crate::ddl::read_job(&row, jobs)? else {
                        continue;
                    };
                    let job = database_names.job(job)?;
                    if let Some(ddl) = Ddl::parse_job(job, row.commit_ts, table)? {
                        ensure!(
                            change.is_none(),
                            "multiple relevant DDL jobs share a commit TSO"
                        );
                        change = Some(ddl);
                    }
                }
            }
            if let Some(ddl) = change {
                crate::delivery::flush(
                    down,
                    table,
                    ts - 1,
                    &mut puller.pipeline,
                    control,
                    pd,
                    jobs,
                )
                .await?;
                puller.pipeline.acknowledge(ts - 1).await?;
                crate::worker::align_ddl(down, feed, ts - 1, control).await?;
                let previous = (
                    table.physical.clone(),
                    table.qualified.clone(),
                    table.needs_old_value(),
                );
                *table = ddl
                    .apply(
                        down,
                        feed,
                        puller.pipeline.checkpoint,
                        table,
                        control,
                        pd,
                        Some((&mut puller.pipeline, jobs)),
                    )
                    .await?;
                puller.pipeline.acknowledge(ts).await?;
                control.sql_floor = ts;
                control.recovery.prune(ts);
                if previous
                    != (
                        table.physical.clone(),
                        table.qualified.clone(),
                        table.needs_old_value(),
                    )
                {
                    return Ok(());
                }
            } else {
                crate::delivery::flush(down, table, ts, &mut puller.pipeline, control, pd, jobs)
                    .await?;
                puller.pipeline.acknowledge(ts).await?;
                control.recovery.prune(ts);
            }
        }
        if resolved > puller.pipeline.checkpoint {
            crate::delivery::flush(
                down,
                table,
                resolved,
                &mut puller.pipeline,
                control,
                pd,
                jobs,
            )
            .await?;
            puller.pipeline.acknowledge(resolved).await?;
        }
    }
}

struct ActiveSubscription {
    route: region_retry::Route,
    request: cdcpb::ChangeDataRequest,
    address: String,
    retry_at: Option<tokio::time::Instant>,
    reload: bool,
}
struct StoreConnection {
    sender: mpsc::Sender<StoreRequest>,
    budget: Arc<Semaphore>,
    pending: VecDeque<cdcpb::ChangeDataRequest>,
    generation: u64,
    task: tokio::task::AbortHandle,
}
#[derive(Debug)]
struct StoreFailure {
    address: String,
    generation: u64,
    error: anyhow::Error,
}
impl std::fmt::Display for StoreFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TiKV store {}: {:#}", self.address, self.error)
    }
}
impl std::error::Error for StoreFailure {}

fn range_start(
    starts: &[(Vec<u8>, Vec<u8>, u64)],
    start: &[u8],
    end: &[u8],
    checkpoint: u64,
) -> u64 {
    starts
        .iter()
        .filter(|(s, e, _)| overlaps(start, end, s, e))
        .map(|(_, _, ts)| *ts)
        .min()
        .unwrap_or(checkpoint)
        .max(checkpoint)
}

fn overlaps(start: &[u8], end: &[u8], other_start: &[u8], other_end: &[u8]) -> bool {
    start < other_end && other_start < end
}

struct RecordPrefixes {
    width: usize,
    keys: HashSet<Vec<u8>>,
}

impl Default for RecordPrefixes {
    fn default() -> Self {
        Self {
            width: 11,
            keys: HashSet::new(),
        }
    }
}

impl RecordPrefixes {
    fn contains(&self, key: &[u8]) -> bool {
        key.get(..self.width)
            .is_some_and(|prefix| self.keys.contains(prefix))
    }
}

#[derive(Default)]
struct SourceRanges(BTreeMap<i64, TableSourceRanges>);

#[derive(Default)]
struct TableSourceRanges {
    ordered: Vec<(Span, u64)>,
    unsorted_ends: bool,
}

impl SourceRanges {
    fn insert(&mut self, span: Span, id: u64) {
        let ranges = self.0.entry(span.table_id).or_default();
        let index = ranges
            .ordered
            .partition_point(|(part, _)| part.start <= span.start);
        ranges.unsorted_ends |= ranges.ordered[..index]
            .last()
            .is_some_and(|(part, _)| part.end > span.end)
            || ranges
                .ordered
                .get(index)
                .is_some_and(|(part, _)| part.end < span.end);
        ranges.ordered.insert(index, (span, id));
    }

    fn iter(&self) -> impl Iterator<Item = &(Span, u64)> {
        self.0.values().flat_map(|ranges| &ranges.ordered)
    }

    fn intersecting<'a>(&'a self, span: &'a Span) -> impl Iterator<Item = &'a (Span, u64)> {
        let candidates = self.0.get(&span.table_id).map_or(&[][..], |ranges| {
            let end = ranges
                .ordered
                .partition_point(|(part, _)| part.start < span.end);
            // A nested range can end before an earlier range; its start still
            // bounds the scan, but its end cannot be used for binary search.
            let start = if ranges.unsorted_ends {
                0
            } else {
                ranges.ordered[..end].partition_point(|(part, _)| part.end <= span.start)
            };
            &ranges.ordered[start..end]
        });
        candidates.iter().filter(|(part, _)| span.start < part.end)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
impl FromIterator<(Span, u64)> for SourceRanges {
    fn from_iter<T: IntoIterator<Item = (Span, u64)>>(items: T) -> Self {
        let mut ranges = Self::default();
        for (span, id) in items {
            ranges.insert(span, id);
        }
        ranges
    }
}

pub struct Puller {
    pub pipeline: Pipeline,
    source_ranges: SourceRanges,
    cached_through: u64,
    retired_span_through: u64,
    coverage: resume::Coverage,
    user_tables: bool,
    observed: bool,
    pd: Pd,
    receiver: mpsc::Receiver<Result<Received>>,
    collector: Option<collector::Receiver>,
    sender: mpsc::Sender<Result<Received>>,
    flow: Flow,
    _tasks: JoinSet<()>,
    retries: region_retry::Retries,
    refresh_tasks: JoinSet<(BTreeSet<u64>, Result<Vec<Subscription>>)>,
    lock_resolver: locks::background::Background,
    puller_spans: Option<span_split::Subscriptions>,
    prefixes: RecordPrefixes,
    data_prefixes: Vec<Vec<u8>>,
    storage_window: Option<crate::storage::Window>,
    spans: Vec<(Vec<u8>, Vec<u8>)>,
    // Each bounded puller owns one logical span, even if another puller uses
    // the same physical Region ID. Topology refreshes keep these bounds.
    span: Option<Span>,
    starts: Vec<(Vec<u8>, Vec<u8>, u64)>,
    future: Vec<(Table, u64)>,
    tick: tokio::time::Interval,
    subscriptions: BTreeMap<u64, ActiveSubscription>,
    stores: BTreeMap<String, StoreConnection>,
    template: cdcpb::ChangeDataRequest,
    last_request_id: u64,
    last_store_generation: u64,
    members: Option<remote::Membership>,
    metrics_subscription: Option<crate::ticdc_metrics::Subscription>,
}
impl Puller {
    pub(crate) async fn sink_delivery(
        &mut self,
        span: &Span,
        after: u64,
        end: u64,
    ) -> Result<Option<collector::SinkDelivery>> {
        let Some(collector) = &self.flow.collector else {
            return Ok(None);
        };
        let Some(first) =
            resume::first_live_commit(&mut self.pipeline, span, after, end, self.cached_through)
                .await?
        else {
            // Resolved-only handlers never block the native collector path.
            return Ok(None);
        };
        let ids = self
            .source_ranges
            .intersecting(span)
            .map(|(_, id)| *id)
            .collect::<Vec<_>>();
        ensure!(!ids.is_empty(), "SQL handler has no subscribed source path");
        Ok(Some(collector.sink_delivery(&ids, first)))
    }

    pub(crate) fn span_frontier(&self, span: &Span) -> Result<u64> {
        if self.source_ranges.is_empty() {
            return Ok(self.pipeline.frontier());
        }
        let mut covered = span.start.as_slice();
        let mut resolved = u64::MAX;
        for (part, id) in self.source_ranges.intersecting(span) {
            ensure!(
                part.start.as_slice() <= covered,
                "source range frontier has a coverage gap"
            );
            covered = covered.max(part.end.as_slice());
            resolved = resolved.min(self.pipeline.region_resolved(*id)?);
        }
        ensure!(
            covered >= span.end.as_slice(),
            "source range frontier is not fully subscribed"
        );
        Ok(resolved)
    }

    pub(crate) async fn acknowledge_span(&mut self, span: &Span, through: u64) -> Result<()> {
        ensure!(
            through <= self.span_frontier(span)?,
            "range acknowledgement exceeds its source frontier"
        );
        self.retired_span_through = self.retired_span_through.max(through);
        let checkpoint = self.pipeline.checkpoint;
        let coverage = &mut self.coverage;
        let mut recorded = checkpoint;
        self.pipeline
            .store
            .acknowledge_span(span, through, |retired| {
                if retired > recorded {
                    // A later cleanup error can still leave this batch retired.
                    coverage.record(span, retired, checkpoint);
                    recorded = retired;
                }
            })
            .await
    }

    pub(crate) fn can_prefetch(&self) -> bool {
        self.future.is_empty() && self.can_extend()
    }

    pub(crate) fn can_extend(&self) -> bool {
        self.span.is_none()
            && self.puller_spans.as_ref().is_none_or(|s| !s.split())
            && self.refresh_tasks.is_empty()
            && !self
                .subscriptions
                .values()
                .any(|s| s.reload || s.retry_at.is_some())
            && self.members.as_ref().map_or(
                self.source_ranges.is_empty(),
                remote::Membership::can_extend,
            )
    }
    /// Scheduled redo only: the scheduler has atomically committed a strict
    /// additive layout. Reuse every unchanged Source path; the new range must
    /// resolve from the exact CREATE checkpoint before global progress.
    pub(crate) async fn extend_redo_create(
        &mut self,
        tables: &[&Table],
        checkpoint: u64,
        control: &mut crate::worker::Control,
    ) -> Result<bool> {
        if self.span.is_some()
            || self.members.is_none()
            || !self.future.is_empty()
            || !self.refresh_tasks.is_empty()
            || self
                .subscriptions
                .values()
                .any(|s| s.reload || s.retry_at.is_some())
            || self.pipeline.checkpoint != checkpoint
            || control.bdr_mode
        {
            return Ok(false);
        }
        remote::extend(self, tables, checkpoint, &[], control, true).await
    }
    /// Add disjoint ranges at an acknowledged DDL barrier. Existing committed
    /// rows, 2PC state and local or managed subscriptions remain owned here.
    pub(crate) async fn extend(
        &mut self,
        tables: &[&Table],
        checkpoint: u64,
        upcoming: &[(Table, u64)],
        control: &mut crate::worker::Control,
    ) -> Result<bool> {
        if !self.can_extend() {
            return Ok(false);
        }
        ensure!(
            self.pipeline.checkpoint == checkpoint,
            "unacknowledged source extension"
        );
        if self.members.is_some() {
            return remote::extend(self, tables, checkpoint, upcoming, control, false).await;
        }
        let mut future = self.future.clone();
        future.retain(|(t, _)| !tables.iter().any(|current| current.id == t.id));
        if future.iter().any(|(_, birth)| *birth <= checkpoint) {
            return Ok(false);
        }
        for (table, birth) in upcoming {
            if *birth > checkpoint
                && !tables.iter().any(|t| t.id == table.id)
                && !future.iter().any(|(t, _)| t.id == table.id)
                && future.iter().map(|(t, _)| t.physical.len()).sum::<usize>()
                    + table.physical.len()
                    <= 32
            {
                future.push((table.clone(), *birth));
            }
        }
        let current = tables.iter().flat_map(|t| t.spans()).collect::<Vec<_>>();
        let upcoming_spans = future
            .iter()
            .flat_map(|(t, birth)| t.spans().into_iter().map(|span| (span, *birth)))
            .collect::<Vec<_>>();
        let desired = current
            .iter()
            .chain(upcoming_spans.iter().map(|(span, _)| span));
        // Index membership without changing the discovery order. A shrink
        // still needs a full rebind, even if other spans were added.
        let added = {
            let existing = self.spans.iter().collect::<HashSet<_>>();
            let requested = desired.clone().collect::<HashSet<_>>();
            if !existing.is_subset(&requested) {
                return Ok(false);
            }
            desired
                .filter(|span| !existing.contains(span))
                .cloned()
                .collect::<Vec<_>>()
        };
        let regions = if added.is_empty() {
            vec![]
        } else {
            self.pd.regions_for_spans(&added).await?
        };
        if !regions.is_empty() && puller_options::split().await.may_split(regions.len()) {
            // Rebind so initial discovery also plans children for newly added
            // tables. Existing requests must keep their own generations.
            return Ok(false);
        }
        if regions.iter().any(|new| {
            self.subscriptions.contains_key(&new.region.id)
                || self.subscriptions.values().any(|old| {
                    overlaps(
                        &old.request.start_key,
                        &old.request.end_key,
                        &new.start,
                        &new.end,
                    )
                })
        }) {
            return Ok(false);
        }
        let (physical, logical) = self.pd.tso().await?;
        let now = (physical as u64) << 18 | logical as u64;
        control
            .table_replicating_ts
            .retain(|id, _| tables.iter().any(|t| t.id == *id && t.present()));
        for table in tables.iter().filter(|t| t.present()) {
            control.table_replicating_ts.entry(table.id).or_insert(now);
        }
        self.set_tables(tables, checkpoint, control);
        for (table, birth) in &future {
            self.add_table(table, *birth, control);
        }
        if !added.is_empty() {
            if let Some(spans) = &mut self.puller_spans {
                spans.extend(
                    tables.iter().copied().chain(future.iter().map(|(t, _)| t)),
                    &added,
                );
            }
        }
        self.future = future;
        if !regions.is_empty() {
            let frontiers = regions
                .iter()
                .map(|r| {
                    // A fresh physical table has no row at or before its CREATE
                    // commit. Its uninitialized range may hold progress there.
                    let current_region = current
                        .iter()
                        .any(|(start, end)| overlaps(start, end, &r.start, &r.end));
                    let start_ts = if current_region {
                        checkpoint
                    } else {
                        upcoming_spans
                            .iter()
                            .filter(|((start, end), _)| overlaps(start, end, &r.start, &r.end))
                            .map(|(_, birth)| *birth)
                            .min()
                            .unwrap_or(checkpoint)
                    };
                    (r.region.id, start_ts)
                })
                .collect::<Vec<_>>();
            self.pipeline.store.begin().await?;
            self.pipeline.replace_regions(&[], &frontiers).await?;
            self.pipeline.store.finish().await?;
        }
        let added = regions.len();
        for region in regions {
            self.last_request_id = self
                .last_request_id
                .checked_add(1)
                .context("CDC request ID exhausted")?;
            let request = cdcpb::ChangeDataRequest {
                region_id: region.region.id,
                region_epoch: region.region.region_epoch,
                checkpoint_ts: self.request_start(&region.start, &region.end, checkpoint),
                start_key: region.start,
                end_key: region.end,
                request_id: self.last_request_id,
                ..self.template.clone()
            };
            self.queue_request(&region.address, request.clone())?;
            self.subscriptions.insert(
                request.region_id,
                ActiveSubscription {
                    route: region_retry::Route::new(region.store_id, region.region.peers),
                    request,
                    address: region.address,
                    retry_at: None,
                    reload: false,
                },
            );
        }
        self.pump_requests();
        log::debug!("extend source subscriptions checkpoint={checkpoint} added_regions={added} active_regions={}",self.subscriptions.len());
        Ok(true)
    }

    fn set_tables(&mut self, tables: &[&Table], checkpoint: u64, control: &crate::worker::Control) {
        self.user_tables = tables
            .iter()
            .any(|table| table.present() && !(table.db == "mysql" && table.name == "tidb_ddl_job"));
        self.prefixes = RecordPrefixes::default();
        self.data_prefixes.clear();
        self.spans.clear();
        self.starts.clear();
        for table in tables {
            self.add_table(table, checkpoint, control);
        }
        control
            .stats
            .source_tables
            .store(self.data_prefixes.len() as u64, Ordering::Relaxed);
    }
    fn add_table(&mut self, table: &Table, checkpoint: u64, control: &crate::worker::Control) {
        let ddl = table.db == "mysql" && table.name == "tidb_ddl_job";
        for id in &table.physical {
            let mut prefix = *b"t\0\0\0\0\0\0\0\0_r";
            prefix[1..9].copy_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            if !ddl {
                self.data_prefixes.push(prefix.to_vec());
            }
            self.prefixes.keys.insert(prefix.to_vec());
        }
        self.spans.extend(table.spans());
        self.starts.extend(
            table
                .spans()
                .into_iter()
                .zip(table.physical.iter())
                .map(|((start, end), id)| (start, end, control.recovery.position(*id, checkpoint))),
        );
    }

    pub async fn connect(
        pd: &mut Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &mut crate::worker::Control,
    ) -> Result<Self> {
        Self::connect_cached(pd, tables, checkpoint, old_values, feed, control, None).await
    }
    pub(crate) async fn connect_cached(
        pd: &mut Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &mut crate::worker::Control,
        resume: Option<Resume>,
    ) -> Result<Self> {
        let (physical, logical) = pd.tso().await?;
        let now = (physical as u64) << 18 | logical as u64;
        if control.replicating_ts == 0 {
            control.replicating_ts = now;
        }
        control
            .table_replicating_ts
            .retain(|id, _| tables.iter().any(|t| t.id == *id && t.present()));
        for table in tables.iter().filter(|t| t.present()) {
            control.table_replicating_ts.entry(table.id).or_insert(now);
        }
        // Normal UPDATE and safe-mode DELETE both require complete preimages.
        let old_values = old_values || control.mq.is_none();
        let members = match &control.authority {
            Some(authority) => Some(
                remote::Membership::new(
                    authority.clone(),
                    feed,
                    tables,
                    pd,
                    control.mq.as_ref().and(control.region_split.as_ref()),
                )
                .await?,
            ),
            None => None,
        };
        // A managed feed always receives assembled events through its
        // collector, including when the log service is on the same capture.
        // The raw TiKV puller belongs to that service; bypassing it here would
        // skip path feedback, queued-only release and replay generations.
        if let Some(members) = members {
            return remote::connect(
                pd, tables, checkpoint, old_values, feed, control, members, resume,
            )
            .await;
        }
        drop(resume);
        Self::connect_local(pd, tables, checkpoint, old_values, feed, control).await
    }
    async fn connect_local(
        pd: &mut Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
    ) -> Result<Self> {
        Self::connect_selection(pd, tables, checkpoint, old_values, feed, control, None).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn connect_selection(
        pd: &mut Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
        span: Option<Span>,
    ) -> Result<Self> {
        let filter_loop = crate::bdr::filter_loop(control.bdr_mode, tables)?;
        let regions = if let Some(span) = &span {
            span.validate(tables)?;
            pd.regions_for_spans(&[(span.start.clone(), span.end.clone())])
                .await?
        } else {
            pd.regions(tables).await?
        };
        let mut puller = Self::empty(
            pd,
            tables,
            checkpoint,
            old_values,
            feed,
            control,
            regions.iter().map(|s| s.region.id).collect(),
        )
        .await?;
        puller.template.filter_loop = filter_loop;
        puller.pipeline.store.bind_spans(pd.codec(), span.iter())?;
        if let Some(span) = span {
            puller.spans = vec![(span.start.clone(), span.end.clone())];
            puller.starts = vec![(
                span.start.clone(),
                span.end.clone(),
                control.recovery.position(span.table_id, checkpoint),
            )];
            puller.span = Some(span);
        }
        puller.puller_spans = span_split::Subscriptions::new(
            tables,
            puller.span.as_ref(),
            &regions,
            pd.keyspace_identity(),
            puller_options::split().await,
        );
        if let Some(children) = puller.puller_spans.as_ref().filter(|s| s.split()) {
            // Region reloads and lock resolution retain these bounds. Sink
            // ownership, row filtering and the checkpoint use the parent.
            puller.spans = children.bounds();
        }
        for Subscription {
            store_id,
            region,
            address,
            start,
            end,
        } in regions
        {
            let start_ts = puller.request_start(&start, &end, checkpoint);
            if !control.recovery.positions.is_empty() {
                log::info!("native region startup region={} checkpoint={start_ts} global_checkpoint={checkpoint}", region.id);
            }
            let request_id = puller
                .puller_spans
                .as_ref()
                .and_then(|s| s.child_request(&start))
                .unwrap_or(region.id);
            let request = cdcpb::ChangeDataRequest {
                region_id: region.id,
                region_epoch: region.region_epoch,
                checkpoint_ts: start_ts,
                start_key: start,
                end_key: end,
                request_id,
                ..puller.template.clone()
            };
            puller.last_request_id = puller.last_request_id.max(request.request_id);
            puller.queue_request(&address, request.clone())?;
            puller.subscriptions.insert(
                region.id,
                ActiveSubscription {
                    route: region_retry::Route::new(store_id, region.peers),
                    request,
                    address,
                    retry_at: None,
                    reload: false,
                },
            );
        }
        puller.pump_requests();
        puller.metrics_subscription = Some(crate::ticdc_metrics::Subscription::new(
            puller.subscriptions.len(),
            puller.flow.bytes,
        ));
        puller.pipeline.store.track_event_store();
        Ok(puller)
    }
    #[allow(clippy::too_many_arguments)]
    async fn empty(
        pd: &Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
        ids: Vec<u64>,
    ) -> Result<Self> {
        Self::empty_reusing(pd, tables, checkpoint, old_values, feed, control, ids, None).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn empty_reusing(
        pd: &Pd,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
        ids: Vec<u64>,
        cached: Option<Resume>,
    ) -> Result<Self> {
        let cached_through = if cached.is_some() { checkpoint } else { 0 };
        let (pipeline, coverage, retired) = if let Some(cached) = cached {
            let (pipeline, coverage, retired) = cached.into_parts();
            (
                pipeline.rebind_sources(ids, checkpoint).await?,
                coverage,
                retired,
            )
        } else {
            let mut pipeline =
                Pipeline::new_shared(ids, checkpoint, feed, control, control.sorter.clone())
                    .await?;
            if let Some(manager) = &control.encryption {
                pipeline.store.enable_encryption(manager, pd).await?;
            }
            (pipeline, resume::Coverage::default(), checkpoint)
        };
        let (sender, receiver) = mpsc::channel(8);
        let flow = Flow {
            readers: control.node_store.as_ref().map(|n| n.readers.clone()),
            scheduling: scheduling::Admission::new(control.region_split.as_ref()),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(control.sorter.queue_bytes() as usize)),
            bytes: control.sorter.queue_bytes(),
            stats: control.stats.clone(),
        };
        let template = cdcpb::ChangeDataRequest {
            header: Some(cdcpb::Header {
                cluster_id: pd.cluster_id,
                // TiKV enables batched resolved timestamps and cluster ID validation at this protocol level.
                client_protocol_version: "5.3.0".into(),
            }),
            extra_op: u32::from(old_values),
            register: Some(cdcpb::change_data_request::Register {}),
            ..Default::default()
        };
        let mut puller = Self {
            pipeline,
            source_ranges: SourceRanges::default(),
            cached_through: 0,
            retired_span_through: 0,
            coverage: resume::Coverage::default(),
            user_tables: false,
            observed: false,
            pd: pd.clone(),
            receiver,
            collector: None,
            sender,
            flow,
            _tasks: JoinSet::new(),
            retries: region_retry::Retries::default(),
            refresh_tasks: JoinSet::new(),
            lock_resolver: locks::background::Background::default(),
            puller_spans: None,
            prefixes: RecordPrefixes::default(),
            data_prefixes: Vec::new(),
            storage_window: control.mq.as_ref().and_then(|sink| sink.storage_window()),
            spans: Vec::new(),
            span: None,
            starts: Vec::new(),
            future: Vec::new(),
            tick: tokio::time::interval(Duration::from_millis(if control.low_latency {
                50
            } else {
                200
            })),
            subscriptions: BTreeMap::new(),
            stores: BTreeMap::new(),
            template,
            last_request_id: 0,
            last_store_generation: 0,
            members: None,
            metrics_subscription: None,
        };
        puller.cached_through = cached_through;
        puller.retired_span_through = retired.max(puller.pipeline.checkpoint);
        puller.coverage = coverage;
        puller.set_tables(tables, checkpoint, control);
        Ok(puller)
    }
    fn request_start(&self, start: &[u8], end: &[u8], checkpoint: u64) -> u64 {
        range_start(&self.starts, start, end, checkpoint)
    }
    fn queue_request(
        &mut self,
        address: &str,
        mut request: cdcpb::ChangeDataRequest,
    ) -> Result<()> {
        // Retained subscription state remains logical across retries. Only
        // this stream-owned copy receives the physical keyspace prefix.
        if self.pd.codec().id().is_some() && request.deregister.is_none() {
            let (start, end) = self
                .pd
                .codec()
                .encode_comparable_range(&request.start_key, &request.end_key)?;
            request.start_key = start;
            request.end_key = end;
        }
        if !self.stores.contains_key(address) {
            self.last_store_generation = self
                .last_store_generation
                .checked_add(1)
                .context("CDC store generation exhausted")?;
            let generation = self.last_store_generation;
            let budget = puller_options::store_budget(address)?;
            let (tx, rx) = mpsc::channel(puller_options::request_capacity()?);
            log::debug!(
                "TiKV request queue store={address} capacity={}",
                tx.max_capacity()
            );
            let sender = self.sender.clone();
            let flow = self.flow.clone();
            let target = address.to_owned();
            let tls = self.pd.tls.clone();
            let task = self._tasks.spawn(async move {
                if let Err(error) = receive(target.clone(), rx, sender.clone(), flow, tls).await {
                    let _ = sender
                        .send(Err(StoreFailure {
                            address: target,
                            generation,
                            error,
                        }
                        .into()))
                        .await;
                }
            });
            self.stores.insert(
                address.to_owned(),
                StoreConnection {
                    sender: tx,
                    budget,
                    pending: VecDeque::new(),
                    generation,
                    task,
                },
            );
        }
        self.stores
            .get_mut(address)
            .unwrap()
            .pending
            .push_back(request);
        Ok(())
    }
    fn pump_requests(&mut self) {
        // Never await a full request channel while holding a received frame.
        // Deregistrations and replacements keep their order on each stream.
        for store in self.stores.values_mut() {
            while let Some(request) = store.pending.front() {
                let Ok(queued) = store.budget.clone().try_acquire_owned() else {
                    break;
                };
                if store
                    .sender
                    .try_send(StoreRequest {
                        request: request.clone(),
                        _queued: queued,
                    })
                    .is_err()
                {
                    break;
                }
                store.pending.pop_front();
            }
        }
    }
    fn current_request(&self, region: u64, request: u64) -> bool {
        self.subscriptions
            .get(&region)
            .is_some_and(|s| s.request.request_id == request)
    }
    async fn retry_due(&mut self) -> Result<()> {
        // The receive task reports transport failures over the inbound queue.
        // Check closed request channels here so a full inbound queue cannot
        // strand replacement subscriptions on a retired stream.
        let closed = self
            .stores
            .iter()
            .filter(|(_, store)| store.sender.is_closed())
            .map(|(address, store)| StoreFailure {
                address: address.clone(),
                generation: store.generation,
                error: anyhow::anyhow!("CDC request stream closed"),
            })
            .collect::<Vec<_>>();
        for failure in closed {
            self.fail_store(failure).await?;
        }
        while let Some(result) = self._tasks.try_join_next() {
            if let Err(error) = result {
                ensure!(error.is_cancelled(), "CDC receive task failed: {error}");
            }
        }
        let now = tokio::time::Instant::now();
        self.retries.expire(now);
        let mut requests = Vec::new();
        let mut reload = BTreeSet::new();
        self.retries.next = None;
        for (&id, subscription) in &mut self.subscriptions {
            let Some(at) = subscription.retry_at else {
                continue;
            };
            // One PD lookup at a time. Completing it rechecks waiting ranges.
            if subscription.reload && !self.refresh_tasks.is_empty() {
                continue;
            }
            if at > now {
                self.retries.wake_at(at);
                continue;
            }
            subscription.retry_at = None;
            if subscription.reload {
                reload.insert(id);
            } else {
                requests.push((subscription.address.clone(), subscription.request.clone()));
            }
        }
        if !reload.is_empty() {
            self.refresh_ranges(reload);
        }
        for (address, request) in requests {
            self.queue_request(&address, request)?;
        }
        self.pump_requests();
        Ok(())
    }
    async fn schedule_retry(
        &mut self,
        region: u64,
        reload: bool,
        minimum: Duration,
    ) -> Result<u64> {
        let checkpoint = self.pipeline.restart_region(region).await?;
        let request = &self.subscriptions[&region].request;
        let checkpoint = self.request_start(&request.start_key, &request.end_key, checkpoint);
        self.last_request_id = self
            .last_request_id
            .checked_add(1)
            .context("CDC request ID exhausted")?;
        let subscription = self
            .subscriptions
            .get_mut(&region)
            .context("unknown CDC subscription")?;
        let address = subscription.address.clone();
        let old_request = subscription.request.clone();
        subscription.request.checkpoint_ts = checkpoint;
        subscription.request.request_id = self.last_request_id;
        let now = tokio::time::Instant::now();
        // A store failure must not shorten a pending ServerIsBusy hint.
        let minimum = subscription
            .retry_at
            .map_or(minimum, |at| minimum.max(at.saturating_duration_since(now)));
        let at = self.retries.schedule(&old_request, now, minimum);
        subscription.retry_at = Some(at);
        log::debug!(
            "TiKV retry scheduled region={region} request={} delay_us={} reload={reload}",
            self.last_request_id,
            (at - now).as_micros()
        );
        subscription.reload = reload;
        self.deregister(&address, &old_request)?;
        Ok(checkpoint)
    }
    fn deregister(&mut self, address: &str, request: &cdcpb::ChangeDataRequest) -> Result<()> {
        if self.stores.contains_key(address) {
            self.queue_request(
                address,
                cdcpb::ChangeDataRequest {
                    header: request.header.clone(),
                    request_id: request.request_id,
                    deregister: Some(cdcpb::change_data_request::Deregister {}),
                    ..Default::default()
                },
            )?;
        }
        Ok(())
    }
    async fn retry_region(&mut self, region: u64, error: cdcpb::Error) -> Result<()> {
        let redirect = self.leader_hint(region, &error);
        let reload = (error.not_leader.is_some() && redirect.is_none())
            || error.region_not_found.is_some()
            || error.epoch_not_match.is_some();
        let minimum = error
            .server_is_busy
            .as_deref()
            .map(region_retry::busy_delay)
            .transpose()?
            .unwrap_or_default();
        let checkpoint = self.schedule_retry(region, reload, minimum).await?;
        if let Some((store, address)) = redirect {
            // schedule_retry deregisters the old ID on its original stream.
            let sub = self.subscriptions.get_mut(&region).unwrap();
            sub.address = address;
            sub.route.redirect(store);
            log::debug!(
                "redirect TiKV region {region} from resolved {checkpoint} to known store {store}"
            );
        }
        log::warn!(
            "retry TiKV region {region} from resolved {checkpoint} with request {}: {error:?}",
            self.last_request_id
        );
        Ok(())
    }
    async fn fail_store(&mut self, failure: StoreFailure) -> Result<()> {
        if self
            .stores
            .get(&failure.address)
            .is_none_or(|s| s.generation != failure.generation)
        {
            return Ok(());
        }
        self.stores.remove(&failure.address).unwrap().task.abort();
        let regions = self
            .subscriptions
            .iter()
            .filter(|(_, s)| s.address == failure.address)
            .map(|(&id, _)| id)
            .collect::<Vec<_>>();
        self.pipeline.store.begin().await?;
        for region in regions {
            self.schedule_retry(region, true, Duration::ZERO).await?;
        }
        self.pipeline.store.finish().await?;
        log::warn!("retry CDC subscriptions after {failure}");
        Ok(())
    }
    fn refresh_ranges(&mut self, due: BTreeSet<u64>) {
        let mut pd = self.pd.clone();
        let spans = self.spans.clone();
        self.refresh_tasks.spawn(async move {
            let discovered =
                tokio::time::timeout(Duration::from_secs(10), pd.regions_for_spans(&spans))
                    .await
                    .context("CDC range lookup timed out")
                    .and_then(|result| result);
            (due, discovered)
        });
    }

    async fn finish_refresh(
        &mut self,
        mut due: BTreeSet<u64>,
        discovered: Result<Vec<Subscription>>,
    ) -> Result<()> {
        // A failed store can schedule a newer request during a PD lookup.
        // Do not dispatch the stale result ahead of the new retry deadline.
        due.retain(|id| {
            self.subscriptions
                .get(id)
                .is_some_and(|s| s.reload && s.retry_at.is_none())
        });
        if !due.is_empty() {
            match discovered {
                Ok(regions) => self.replace_ranges(due, regions).await?,
                Err(error) => {
                    log::warn!("retry CDC range lookup: {error:#}");
                    let at = tokio::time::Instant::now() + Duration::from_millis(100);
                    for id in due {
                        self.subscriptions.get_mut(&id).unwrap().retry_at = Some(at);
                    }
                }
            }
        }
        self.retry_due().await
    }
    async fn replace_ranges(
        &mut self,
        mut removed: BTreeSet<u64>,
        discovered: Vec<Subscription>,
    ) -> Result<()> {
        let mut added = BTreeSet::new();
        // A merged region can cover another live subscription. Include the
        // complete overlap component, while leaving disjoint regions untouched.
        loop {
            let old_len = removed.len();
            for new in &discovered {
                if removed.iter().any(|id| {
                    let old = &self.subscriptions[id].request;
                    overlaps(&old.start_key, &old.end_key, &new.start, &new.end)
                }) {
                    added.insert(new.region.id);
                    for (&id, old) in &self.subscriptions {
                        if overlaps(
                            &old.request.start_key,
                            &old.request.end_key,
                            &new.start,
                            &new.end,
                        ) {
                            removed.insert(id);
                        }
                    }
                }
            }
            if removed.len() == old_len {
                break;
            }
        }
        let mut replacements = Vec::new();
        for new in discovered
            .into_iter()
            .filter(|s| added.contains(&s.region.id))
        {
            let resolved = removed
                .iter()
                .filter(|id| {
                    let old = &self.subscriptions[id].request;
                    overlaps(&old.start_key, &old.end_key, &new.start, &new.end)
                })
                .map(|id| self.pipeline.region_resolved(*id))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .min()
                .context("replacement has no previous range")?;
            let resolved = self.request_start(&new.start, &new.end, resolved);
            replacements.push((new, resolved));
        }
        ensure!(
            !replacements.is_empty(),
            "PD did not cover the failed range"
        );
        let frontiers = replacements
            .iter()
            .map(|(s, ts)| (s.region.id, *ts))
            .collect::<Vec<_>>();
        self.pipeline.store.begin().await?;
        self.pipeline
            .replace_regions(&removed.iter().copied().collect::<Vec<_>>(), &frontiers)
            .await?;
        self.pipeline.store.finish().await?;
        for id in removed {
            let old = self.subscriptions.remove(&id).unwrap();
            self.deregister(&old.address, &old.request)?;
        }
        for (new, resolved) in replacements {
            self.last_request_id = self
                .last_request_id
                .checked_add(1)
                .context("CDC request ID exhausted")?;
            let request = cdcpb::ChangeDataRequest {
                region_id: new.region.id,
                region_epoch: new.region.region_epoch,
                checkpoint_ts: resolved,
                start_key: new.start,
                end_key: new.end,
                request_id: self.last_request_id,
                ..self.template.clone()
            };
            log::info!(
                "resubscribe TiKV region {} from resolved {resolved} with request {} at {}",
                request.region_id,
                request.request_id,
                new.address
            );
            self.queue_request(&new.address, request.clone())?;
            self.subscriptions.insert(
                request.region_id,
                ActiveSubscription {
                    route: region_retry::Route::new(new.store_id, new.region.peers),
                    request,
                    address: new.address,
                    retry_at: None,
                    reload: false,
                },
            );
        }
        let unused = self
            .stores
            .keys()
            .filter(|address| !self.subscriptions.values().any(|s| &s.address == *address))
            .cloned()
            .collect::<Vec<_>>();
        for address in unused {
            self.stores.remove(&address).unwrap().task.abort();
        }
        self.pump_requests();
        Ok(())
    }
    pub(crate) fn layout_revision(&self) -> Option<u64> {
        self.members
            .as_ref()
            .map(remote::Membership::layout_revision)
    }

    pub(crate) fn swap_delivery_window(&mut self, window: &mut Option<crate::storage::Window>) {
        std::mem::swap(&mut self.storage_window, window);
    }

    /// Poll at complete frame boundaries. Callers must await this operation;
    /// an idle frontier lets them renew leases without cancelling frame writes.
    pub async fn next(&mut self, control: &mut crate::worker::Control) -> Result<Option<u64>> {
        let deadline = self.storage_window.as_ref().map(|window| window.deadline());
        let wake = async move {
            if let Some(deadline) = deadline {
                tokio::time::sleep_until(deadline).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let Some(frontier) = self.next_or_wake(control, wake).await? else {
            return Ok(None);
        };
        let Some(window) = &mut self.storage_window else {
            return Ok(Some(frontier));
        };
        let due = window.due(tokio::time::Instant::now());
        let budget = window.budget.min(control.sorter.batch_bytes());
        let quota = self
            .pipeline
            .store
            .stats
            .pending_bytes
            .load(Ordering::Relaxed)
            >= budget as u64;
        if due
            || quota
            || frontier == self.pipeline.checkpoint
            || control.check_finished(frontier).is_err()
        {
            return Ok(Some(frontier));
        }
        let barrier = self.data_prefixes.is_empty()
            || self
                .pipeline
                .store
                .first_outside(
                    self.pipeline.checkpoint.saturating_add(1),
                    frontier,
                    &self.data_prefixes,
                )
                .await?
                .is_some();
        if barrier || self.pipeline.store.first(frontier).await?.is_none() {
            Ok(Some(frontier))
        } else {
            // Return an idle checkpoint so the caller renews leases. The raw
            // rows remain in the disk sorter until publication is acknowledged.
            Ok(Some(self.pipeline.checkpoint))
        }
    }

    async fn collect_message<F, Fut>(
        &mut self,
        message: cdcpb::ChangeDataEvent,
        control: &crate::worker::Control,
        mut admit: F,
    ) -> Result<()>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        // Synthetic source ranges have already passed the remote collector.
        // A direct single-capture subscription can still have membership state.
        let collect = self.source_ranges.is_empty() && control.source_collector;
        let observe = self.metrics_subscription.is_some();
        let mut resolved_events = 0;
        self.pipeline.store.begin().await?;
        for event in message.events {
            if !self.current_request(event.region_id, event.request_id) {
                continue;
            }
            match event.event {
                Some(Event::Entries(entries)) => {
                    for mut row in entries.entries {
                        // Frames from obsolete requests were fenced above.
                        // Remote collectors already return logical row keys.
                        if self.source_ranges.is_empty()
                            && self.pd.codec().id().is_some()
                            && row.r#type != 5
                        {
                            row.key = self.pd.codec().decode_key(&row.key)?.to_vec();
                        }
                        if row.r#type == 5
                            || (self.prefixes.contains(&row.key)
                                && self
                                    .span
                                    .as_ref()
                                    .is_none_or(|span| span.contains(&row.key)))
                        {
                            let initialized =
                                row.r#type == cdcpb::event::LogType::Initialized as i32;
                            if collect {
                                if !self
                                    .pipeline
                                    .push_admitted(event.region_id, row, &mut admit)
                                    .await?
                                {
                                    let checkpoint = self
                                        .schedule_retry(event.region_id, false, Duration::ZERO)
                                        .await?;
                                    log::info!("received a dropEvent, need to reset the dispatcher; direct feed={} region={} checkpoint={checkpoint}",self.pipeline.feed,event.region_id);
                                    break;
                                }
                            } else {
                                self.pipeline.push(event.region_id, row).await?;
                            }
                            if initialized {
                                let sub = self.subscriptions.get_mut(&event.region_id).unwrap();
                                sub.route.initialized();
                                self.retries.initialized(&sub.request);
                            }
                        }
                    }
                }
                Some(Event::ResolvedTs(ts)) => {
                    resolved_events += 1;
                    self.pipeline.resolve(&[event.region_id], ts);
                }
                Some(Event::Error(error)) => {
                    if (error.congested.is_some()
                        || error.server_is_busy.is_some()
                        || error.not_leader.is_some()
                        || error.region_not_found.is_some()
                        || error.epoch_not_match.is_some())
                        && error.duplicate_request.is_none()
                        && error.compatibility.is_none()
                        && error.cluster_id_mismatch.is_none()
                    {
                        self.retry_region(event.region_id, error).await?;
                    } else {
                        bail!("TiKV region {}: {error:?}", event.region_id);
                    }
                }
                None => {}
            }
        }
        if let Some(resolved) = message.resolved_ts {
            resolved_events += 1;
            let regions = resolved
                .regions
                .into_iter()
                .filter(|id| self.current_request(*id, resolved.request_id))
                .collect::<Vec<_>>();
            self.pipeline.resolve(&regions, resolved.ts);
        }
        self.pipeline.store.finish().await?;
        if observe {
            let input_event = &crate::ticdc_metrics::CAPTURE.store_input;
            input_event
                .with_label_values(&["resolved"])
                .inc_by(resolved_events);
        }
        Ok(())
    }

    /// A sink completion may yield at a frame boundary, but must never cancel
    /// the sorter transaction for a frame that has already been received.
    pub(crate) async fn next_or_wake(
        &mut self,
        control: &mut crate::worker::Control,
        wake: impl std::future::Future<Output = ()>,
    ) -> Result<Option<u64>> {
        tokio::pin!(wake);
        // A SQL span blocks its collector path until the writer returns. After
        // a slow commit, several complete local intervals may already be queued.
        // Admit these as separate collector batches before starting the next
        // sink task. Never wait for another frame once data is deliverable.
        let mut ready = false;
        let mut frames_left = 16u8;
        let mut bytes_left = control.sorter.batch_bytes() as u64;
        loop {
            control.stats.source_resolved_ts.store(
                if self.user_tables && self.observed {
                    self.pipeline.frontier()
                } else {
                    0
                },
                Ordering::Relaxed,
            );
            tokio::select! {
                biased;
                _ = control.cancelled() => return Ok(None),
                _ = &mut wake => return Ok(Some(control.delivery_frontier(self.pipeline.frontier()))),
                Some(result) = self.refresh_tasks.join_next(), if !self.refresh_tasks.is_empty() => {
                    let (due, discovered) = result.context("CDC range lookup task failed")?;
                    self.finish_refresh(due, discovered).await?;
                },
                _ = async { tokio::time::sleep_until(self.retries.next.unwrap()).await },
                    if self.retries.next.is_some() => {
                    self.retry_due().await?;
                },
                _ = self.tick.tick() => {
                    if let Some(members) = &mut self.members { members.check().await?; }
                    self.retry_due().await?;
                    if let Some(subscription) = &mut self.metrics_subscription {
                        subscription.update(self.subscriptions.len());
                        subscription.queued(self.flow.stats.queued_bytes.load(Ordering::Relaxed));
                        if self.pipeline.initialized() {
                            subscription.resolved(self.pipeline.frontier());
                        }
                    }
                    control.stats.source_subscriptions.store(
                        (self.subscriptions.len() + self.source_ranges.iter().count()) as u64,
                        Ordering::Relaxed,
                    );
                    // Remote readers own the physical subscriptions and their
                    // lock cleanup. Synthetic range IDs are not TiKV regions.
                    if self.source_ranges.is_empty() {
                        if let Some(spans) = &mut self.puller_spans {
                            spans.inspect(&self.subscriptions, &self.pipeline);
                        }
                        self.lock_resolver.poll(&self.pd, &self.spans, self.subscriptions.iter().map(|(&id, subscription)| locks::background::RegionState {
                            id, request: subscription.request.request_id,
                            resolved: self.pipeline.region_resolved(id).unwrap(),
                            initialized: subscription.retry_at.is_none() && !subscription.reload && self.pipeline.region_initialized(id),
                            start: &subscription.request.start_key, end: &subscription.request.end_key,
                        }));
                    }
                    return Ok(Some(control.delivery_frontier(self.pipeline.frontier())));
                },
                message = async {
                    match &mut self.collector {
                        Some(collector) => collector.recv().await,
                        None => self.receiver.recv().await,
                    }
                } => {
                    let received = match message.context("all CDC subscriptions stopped")? {
                        Ok(received) => received,
                        Err(error) => match error.downcast::<StoreFailure>() {
                            Ok(failure) => { self.fail_store(failure).await?; continue; },
                            Err(error) => {
                                if error.is::<remote::RemoteFailure>() {
                                    if let Some(members) = &mut self.members {
                                        // A retired remote subscription can fail before
                                        // the periodic check. Only our own authoritative
                                        // parent and routing snapshot can classify that
                                        // service error as expected reconfiguration.
                                        members.check_now().await?;
                                    }
                                }
                                return Err(error);
                            },
                        },
                    };
                    let rows = received.interval.as_ref().map(|p| p.rows).unwrap_or_else(|| {
                        received.message.events.iter().map(|event| match &event.event {
                            Some(Event::Entries(entries)) => entries.entries.len() as u64,
                            _ => 0,
                        }).sum()
                    });
                    let bytes = received._charge.bytes + received._batch_charges.iter()
                        .map(|charge| charge.bytes).sum::<u64>();
                    let events = received.message.events.len();
                    if self.collector.is_some() {
                        crate::ticdc_metrics::pipeline::received_events(
                            &received.message, control.collector_sql, received.interval.as_ref().map(|p| p.first),
                        );
                    }
                    let started = std::time::Instant::now();
                    let previous = self.pipeline.frontier();
                    let result = if let Some(part) = received.interval {
                        let event = &received.message.events[0];
                        ensure!(self.current_request(event.region_id, event.request_id), "stale local source interval");
                        let consumed = self.pipeline.region_resolved(event.region_id)?;
                        let through = part.through;
                        self.pipeline.store.attach_interval(part, consumed).await?;
                        self.pipeline.resolve(&[event.region_id], through);
                        Ok(())
                    } else {
                        self.collect_message(received.message, control, || async {
                            !crate::failpoints::active("ticdc-rs/collector/InjectDropEvent").await
                        }).await
                    };
                    control.stats.telemetry.record("puller", started.elapsed(), result.is_ok(), rows, bytes);
                    if result.is_ok() && self.collector.is_some() {
                        crate::ticdc_metrics::pipeline::collector_batch(&self.pipeline.feed, events, bytes, started.elapsed());
                    }
                    result?;
                    // A reset after admission must replay from the last acknowledged
                    // checkpoint, without acknowledging this frame to the collector.
                    if rows > 1 && self.user_tables && crate::failpoints::active(
                        "ticdc-rs/eventcollector/InjectResetDispatcherAfterBatchDataEvents").await {
                        log::info!("inject InjectResetDispatcherAfterBatchDataEvents feed={} rows={rows}", self.pipeline.feed);
                        return Err(remote::Reconfigure("reset after batch data events").into());
                    }
                    if let Some(delivery) = received.delivery {
                        let resolved = self.pipeline.region_resolved(delivery.path())?;
                        delivery.complete(resolved);
                    }
                    self.observed = true;
                    // Publish only after the whole frame and collector receipt.
                    // Even an idle table must promptly advance its remote range:
                    // it may be the last one holding back a cross-table commit.
                    // Span and broker writers need DDL and table frontiers before
                    // they can admit data. Don't wait for a producer tick followed
                    // by a collector tick. Idle collectors still wake on the tick.
                    if !ready && (!control.source_collector || control.low_latency || control.ordered_transactions
                        || control.span_sinks || control.broker_sink)
                    {
                        let frontier = control.delivery_frontier(self.pipeline.frontier());
                        if frontier > previous && frontier > self.pipeline.checkpoint
                            && (!control.source_collector
                                || self.pipeline.store.first(frontier).await?.is_some())
                        {
                            ready = true;
                        }
                    }
                    if ready {
                        frames_left -= 1;
                        bytes_left = bytes_left.saturating_sub(bytes);
                        if !control.span_sinks || !control.collector_sql || self.collector.is_none()
                            || frames_left == 0 || bytes_left == 0
                            || self.flow.stats.pending_bytes.load(Ordering::Relaxed) >= control.sorter.disk_budget() / 2
                        {
                            control.stats.source_resolved_ts.store(
                                if self.user_tables { self.pipeline.frontier() } else { 0 },
                                Ordering::Relaxed,
                            );
                            return Ok(Some(control.delivery_frontier(self.pipeline.frontier())));
                        }
                    }
                },
                // Biased select polls the receiver first. The ready branch
                // does not cancel an admitted frame or add a batching timer.
                _ = std::future::ready(()), if ready =>
                    return Ok(Some(control.delivery_frontier(self.pipeline.frontier()))),
            }
        }
    }
}

#[cfg(test)]
mod range_live_test {
    use super::*;
    use sqlx::Connection;

    async fn timestamp(pd: &mut Pd) -> u64 {
        let (physical, logical) = pd.tso().await.unwrap();
        ((physical as u64) << 18) | logical as u64
    }

    async fn drain(
        puller: &mut Puller,
        control: &mut crate::worker::Control,
        target: u64,
    ) -> Vec<cdcpb::event::Row> {
        tokio::time::timeout(Duration::from_secs(30), async {
            while puller.next(control).await.unwrap().unwrap() < target {}
        })
        .await
        .unwrap();
        let mut rows = Vec::new();
        while let Some(ts) = puller.pipeline.store.first(target).await.unwrap() {
            let batch = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
            assert!(!batch.is_empty());
            rows.extend(batch);
            puller.pipeline.acknowledge(ts).await.unwrap();
        }
        puller.pipeline.acknowledge(target).await.unwrap();
        rows
    }

    fn keys(table: &Table, ids: &[i64]) -> Vec<Vec<u8>> {
        ids.iter()
            .map(|id| {
                [
                    table.prefix.clone(),
                    ((*id as u64) ^ (1 << 63)).to_be_bytes().to_vec(),
                ]
                .concat()
            })
            .collect()
    }

    fn check_rows(rows: &[cdcpb::event::Row], expected: &[Vec<u8>], span: &Span) {
        assert!(rows.iter().all(|r| span.contains(&r.key)));
        let mut actual = rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>();
        actual.sort();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    #[ignore = "requires a real TiDB/TiKV source and LOGICAL_SPAN_WORKDIR"]
    async fn independently_owned_logical_ranges_on_real_tikv() {
        let root = std::path::PathBuf::from(std::env::var("LOGICAL_SPAN_WORKDIR").unwrap());
        assert!(
            !root.exists(),
            "preserve every earlier run: {}",
            root.display()
        );
        std::fs::create_dir_all(&root).unwrap();
        let receipt = root.join("verification.json");
        std::fs::write(&receipt, "{\"completed\":false}\n").unwrap();
        let mut pd = Pd::connect(&std::env::var("LOGICAL_SPAN_PD").unwrap())
            .await
            .unwrap();
        let mut up =
            sqlx::MySqlConnection::connect(&std::env::var("LOGICAL_SPAN_UPSTREAM").unwrap())
                .await
                .unwrap();
        let db = format!("logical_span_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE {db}"))
            .execute(&mut up)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE {db}.t(id INT PRIMARY KEY, v INT)"))
            .execute(&mut up)
            .await
            .unwrap();
        let table = Table::load(
            &reqwest::Client::new(),
            &format!(
                "{}/schema/{db}/t",
                std::env::var("LOGICAL_SPAN_STATUS")
                    .unwrap()
                    .trim_end_matches('/')
            ),
            &db,
            "t",
        )
        .await
        .unwrap();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&keys(&table, &[3]).remove(0));
        let left_span = Span {
            table_id: table.physical[0],
            start: start.clone(),
            end: middle.clone(),
        };
        let right_span = Span {
            table_id: table.physical[0],
            start: middle,
            end: end.clone(),
        };
        let checkpoint = timestamp(&mut pd).await;
        sqlx::query(&format!(
            "INSERT INTO {db}.t VALUES(1,10),(2,20),(3,30),(4,40)"
        ))
        .execute(&mut up)
        .await
        .unwrap();
        let initial = timestamp(&mut pd).await;
        let (_left_stop, mut left_control) = crate::worker::Control::new(String::new());
        let (_right_stop, mut right_control) = crate::worker::Control::new(String::new());
        left_control.sorter_dir = root.join("left-first");
        right_control.sorter_dir = root.join("right");
        let mut left = Puller::connect_selection(
            &mut pd,
            &[&table],
            checkpoint,
            true,
            "logical-live",
            &left_control,
            Some(left_span.clone()),
        )
        .await
        .unwrap();
        let mut right = Puller::connect_selection(
            &mut pd,
            &[&table],
            checkpoint,
            true,
            "logical-live",
            &right_control,
            Some(right_span.clone()),
        )
        .await
        .unwrap();
        let shared = left
            .subscriptions
            .keys()
            .filter(|id| right.subscriptions.contains_key(id))
            .copied()
            .collect::<Vec<_>>();
        assert!(
            !shared.is_empty(),
            "this probe must exercise two streams sharing a physical Region"
        );
        let left_rows = drain(&mut left, &mut left_control, initial).await;
        let right_rows = drain(&mut right, &mut right_control, initial).await;
        check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
        check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
        println!("PASS: independent initial scans share actual TiKV regions {shared:?}");
        drop(left);
        // Reopen from an acknowledged native/pending prefix ahead of the root.
        // The old initial rows must not be emitted again by the new span owner.
        left_control.sorter_dir = root.join("left-restarted");
        left_control
            .recovery
            .positions
            .entry(table.physical[0])
            .or_default()
            .ts = initial;
        sqlx::query(&format!("UPDATE {db}.t SET v=v+1"))
            .execute(&mut up)
            .await
            .unwrap();
        let updated = timestamp(&mut pd).await;
        let mut left = Puller::connect_selection(
            &mut pd,
            &[&table],
            checkpoint,
            true,
            "logical-live",
            &left_control,
            Some(left_span.clone()),
        )
        .await
        .unwrap();
        assert!(left
            .subscriptions
            .values()
            .all(|s| s.request.checkpoint_ts == initial));
        let left_rows = drain(&mut left, &mut left_control, updated).await;
        let right_rows = drain(&mut right, &mut right_control, updated).await;
        check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
        check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
        assert!(left_rows
            .iter()
            .chain(&right_rows)
            .all(|r| !r.old_value.is_empty() && r.commit_ts > initial));
        assert_eq!(left_rows[0].commit_ts, right_rows[0].commit_ts);
        println!("PASS: a new range owner starts at the acknowledged prefix; sibling updates keep their preimages and shared transaction TSO");
        sqlx::query(&format!("SPLIT TABLE {db}.t BY (2),(4)"))
            .execute(&mut up)
            .await
            .unwrap();
        assert!(pd.regions_for_span(start, end).await.unwrap().len() >= 3);
        sqlx::query(&format!("UPDATE {db}.t SET v=v+1"))
            .execute(&mut up)
            .await
            .unwrap();
        let split = timestamp(&mut pd).await;
        let left_rows = drain(&mut left, &mut left_control, split).await;
        let right_rows = drain(&mut right, &mut right_control, split).await;
        check_rows(&left_rows, &keys(&table, &[1, 2]), &left_span);
        check_rows(&right_rows, &keys(&table, &[3, 4]), &right_span);
        for (puller, span) in [(&left, &left_span), (&right, &right_span)] {
            assert!(puller
                .subscriptions
                .values()
                .all(|s| span.start <= s.request.start_key && s.request.end_key <= span.end));
        }
        println!("PASS: physical Region splitting keeps both logical subscriptions inside their own key bounds");
        drop(left);
        sqlx::query(&format!("INSERT INTO {db}.t VALUES(5,50)"))
            .execute(&mut up)
            .await
            .unwrap();
        let closed = timestamp(&mut pd).await;
        let right_rows = drain(&mut right, &mut right_control, closed).await;
        check_rows(&right_rows, &keys(&table, &[5]), &right_span);
        println!("PASS: closing one logical owner leaves the sibling's actual TiKV stream live");
        drop(right);
        sqlx::query(&format!("DROP DATABASE {db}"))
            .execute(&mut up)
            .await
            .unwrap();
        up.close().await.unwrap();
        let value = serde_json::json!({"completed":true,"real_tikv":true,"shared_initial_regions":shared,
        "checkpoint":checkpoint,"acknowledged_prefix":initial,"updated":updated,"physical_split":split,
        "sibling_after_close":closed,"left_span":left_span,"right_span":right_span,"checks":4,
        "scope":"independent bounded source subscriptions; does not qualify split/merge scheduling or independent sink ownership"});
        std::fs::write(receipt, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::cdcpb::event::{Entries, LogType, Row};

    fn raw_area_flow() -> Flow {
        Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            limit: Arc::new(Semaphore::new(10)),
            bytes: 10,
            stats: Arc::default(),
            raw_pause: Arc::default(),
        }
    }
    #[test]
    fn raw_area_thresholds_match_native_puller_feedback() {
        let samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/puller-area-native.json"
        ))
        .unwrap();
        assert_eq!(samples.len(), 90);
        for sample in samples {
            assert_eq!(
                raw_area_feedback(
                    sample["paused"].as_bool().unwrap(),
                    sample["pending"].as_u64().unwrap(),
                    sample["budget"].as_u64().unwrap().try_into().unwrap(),
                ),
                (
                    sample["pause"].as_bool().unwrap(),
                    sample["resume"].as_bool().unwrap()
                ),
                "{sample}"
            );
        }
    }
    #[tokio::test]
    async fn raw_area_hysteresis_blocks_every_store_until_strictly_below_half() {
        let flow = raw_area_flow();
        let first = flow.raw_charge(5, std::future::ready(false)).await.unwrap();
        let second = flow.raw_charge(3, std::future::ready(false)).await.unwrap();
        assert_eq!(*flow.raw_pause.lock().await, Some(6));
        let peer = flow.clone();
        let next = peer.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        drop(second);
        // Exactly 50% is still paused; the waiter does not consume a byte charge.
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 5);
        drop(first);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 1);
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn raw_area_injected_pause_requires_a_real_pending_size_decrease() {
        let flow = raw_area_flow();
        let held = flow.raw_charge(3, std::future::ready(true)).await.unwrap();
        assert_eq!(*flow.raw_pause.lock().await, Some(8));
        let next = flow.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 3);
        drop(held);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
    }
    #[tokio::test]
    async fn raw_area_cancel_restores_probe_and_injection_permits_and_accounting() {
        let flow = raw_area_flow();
        let held = flow.raw_charge(8, std::future::ready(false)).await.unwrap();
        let peer = flow.clone();
        let mut wait =
            tokio::spawn(async move { peer.raw_charge(1, std::future::ready(false)).await });
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut wait)
            .await
            .is_err());
        wait.abort();
        assert!(matches!(wait.await, Err(error) if error.is_cancelled()));
        assert_eq!(flow.limit.available_permits(), 2);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 8);
        drop(held);
        let started = Arc::new(tokio::sync::Notify::new());
        let notify = started.clone();
        let peer = flow.clone();
        let wait = tokio::spawn(async move {
            peer.raw_charge(2, async {
                notify.notify_one();
                std::future::pending::<bool>().await
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 2);
        wait.abort();
        assert!(matches!(wait.await, Err(error) if error.is_cancelled()));
        assert_eq!(flow.limit.available_permits(), 10);
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
        let next = flow.raw_charge(1, std::future::ready(false)).await.unwrap();
        assert_eq!(flow.limit.available_permits(), 9);
        drop(next);
    }
    #[tokio::test]
    async fn raw_area_oversized_frame_is_exclusive_and_allows_progress_after_release() {
        let flow = raw_area_flow();
        let held = flow
            .raw_charge(20, std::future::ready(false))
            .await
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 20);
        assert_eq!(flow.limit.available_permits(), 0);
        let next = flow.raw_charge(1, std::future::ready(false));
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut next)
            .await
            .is_err());
        drop(held);
        let admitted = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(flow.stats.queued_bytes.load(Ordering::Relaxed), 1);
        assert_eq!(flow.limit.available_permits(), 9);
        drop(admitted);
    }

    type Frames = mpsc::Receiver<Result<cdcpb::ChangeDataEvent, tonic::Status>>;
    #[derive(Clone, Default)]
    struct PdState {
        topology: Arc<tokio::sync::Mutex<Vec<Subscription>>>,
        unavailable: Arc<std::sync::atomic::AtomicBool>,
        leader: Arc<std::sync::Mutex<String>>,
        forwarded: Arc<std::sync::Mutex<Vec<String>>>,
        lookup_gate: Arc<tokio::sync::Mutex<Option<Arc<tokio::sync::Notify>>>>,
        lookup_calls: Arc<std::sync::atomic::AtomicUsize>,
        member_calls: Arc<std::sync::atomic::AtomicUsize>,
        member_delay_ms: Arc<std::sync::atomic::AtomicU64>,
        gc_actual: Arc<std::sync::atomic::AtomicU64>,
        gc_service_actual: Arc<std::sync::atomic::AtomicU64>,
        gc_points: Arc<std::sync::Mutex<Vec<u64>>>,
    }
    fn pd_header() -> Option<pdpb::ResponseHeader> {
        Some(pdpb::ResponseHeader {
            cluster_id: 42,
            error: None,
        })
    }
    #[derive(Clone)]
    struct Rpc {
        requests: mpsc::Sender<cdcpb::ChangeDataRequest>,
        responses: Arc<tokio::sync::Mutex<VecDeque<Frames>>>,
        pd: PdState,
        closed: Arc<std::sync::atomic::AtomicUsize>,
    }
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, tonic::Status>>;
        async fn tso(
            &self,
            request: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<tonic::Response<Self::TsoStream>, tonic::Status> {
            let forwarded = request
                .metadata()
                .get("pd-forwarded-host")
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            assert_eq!(forwarded, *self.pd.leader.lock().unwrap());
            self.pd.forwarded.lock().unwrap().push(forwarded);
            let mut requests = request.into_inner();
            let request = requests.message().await?.unwrap();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            assert_eq!(request.count, 1);
            let (tx, rx) = mpsc::channel(1);
            let response = pdpb::TsoResponse {
                header: pd_header(),
                count: 1,
                timestamp: Some(pdpb::Timestamp {
                    physical: 1,
                    logical: 2,
                    suffix_bits: 0,
                }),
            };
            tokio::spawn(async move {
                // PD followers dispatch TSO asynchronously. A client half-close
                // can finish the RPC before that dispatch returns its response.
                tokio::select! {
                    _ = requests.message() => {},
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {
                        let _ = tx.send(Ok(response)).await;
                    },
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }
        async fn get_members(
            &self,
            _: tonic::Request<pdpb::GetMembersRequest>,
        ) -> Result<tonic::Response<pdpb::GetMembersResponse>, tonic::Status> {
            self.pd.member_calls.fetch_add(1, Ordering::SeqCst);
            let delay = self.pd.member_delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if self.pd.unavailable.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("PD unavailable"));
            }
            Ok(tonic::Response::new(pdpb::GetMembersResponse {
                members: Vec::new(),
                header: pd_header(),
                leader: Some(pdpb::Member {
                    client_urls: vec![self.pd.leader.lock().unwrap().clone()],
                }),
            }))
        }
        async fn get_region(
            &self,
            request: tonic::Request<pdpb::GetRegionRequest>,
        ) -> Result<tonic::Response<pdpb::GetRegionResponse>, tonic::Status> {
            self.pd.lookup_calls.fetch_add(1, Ordering::SeqCst);
            if self.pd.unavailable.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("PD unavailable"));
            }
            let gate = self.pd.lookup_gate.lock().await.clone();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let request = request.into_inner();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            let topology = self.pd.topology.lock().await;
            let region = topology
                .iter()
                .find(|s| {
                    s.region.start_key <= request.region_key
                        && (s.region.end_key.is_empty() || request.region_key < s.region.end_key)
                })
                .ok_or_else(|| tonic::Status::not_found("region"))?;
            Ok(tonic::Response::new(pdpb::GetRegionResponse {
                header: pd_header(),
                region: Some(region.region.clone()),
                leader: Some(metapb::Peer {
                    id: region.region.id,
                    store_id: region.region.id,
                }),
            }))
        }
        async fn get_all_stores(
            &self,
            _: tonic::Request<crate::pdpb::GetAllStoresRequest>,
        ) -> std::result::Result<tonic::Response<crate::pdpb::GetAllStoresResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused fixture request"))
        }
        async fn get_store(
            &self,
            request: tonic::Request<pdpb::GetStoreRequest>,
        ) -> Result<tonic::Response<pdpb::GetStoreResponse>, tonic::Status> {
            let id = request.into_inner().store_id;
            let topology = self.pd.topology.lock().await;
            let store = topology
                .iter()
                .find(|s| s.region.id == id)
                .ok_or_else(|| tonic::Status::not_found("store"))?;
            Ok(tonic::Response::new(pdpb::GetStoreResponse {
                header: pd_header(),
                store: Some(metapb::Store {
                    id,
                    address: store.address.clone(),
                    ..Default::default()
                }),
            }))
        }
        async fn get_region_by_id(
            &self,
            _: tonic::Request<crate::pdpb::GetRegionByIdRequest>,
        ) -> Result<tonic::Response<crate::pdpb::GetRegionResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented(
                "fixture does not resolve locks",
            ))
        }
        async fn get_gc_safe_point(
            &self,
            request: tonic::Request<pdpb::GetGcSafePointRequest>,
        ) -> Result<tonic::Response<pdpb::GetGcSafePointResponse>, tonic::Status> {
            if !self.gc_forwarded(request.metadata()) {
                return Err(tonic::Status::unavailable("not leader"));
            }
            assert_eq!(request.into_inner().header.unwrap().cluster_id, 42);
            Ok(tonic::Response::new(pdpb::GetGcSafePointResponse {
                header: pd_header(),
                safe_point: self.pd.gc_actual.load(Ordering::SeqCst).max(1),
            }))
        }
        async fn update_service_gc_safe_point(
            &self,
            request: tonic::Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<tonic::Response<pdpb::UpdateServiceGcSafePointResponse>, tonic::Status>
        {
            if !self.gc_forwarded(request.metadata()) {
                return Err(tonic::Status::unavailable("not leader"));
            }
            let request = request.into_inner();
            assert_eq!(request.header.unwrap().cluster_id, 42);
            self.pd.gc_points.lock().unwrap().push(request.safe_point);
            Ok(tonic::Response::new(
                pdpb::UpdateServiceGcSafePointResponse {
                    header: pd_header(),
                    min_safe_point: request
                        .safe_point
                        .max(self.pd.gc_service_actual.load(Ordering::SeqCst)),
                    ..Default::default()
                },
            ))
        }
    }
    impl Rpc {
        fn gc_forwarded(&self, metadata: &tonic::metadata::MetadataMap) -> bool {
            let forwarded = metadata
                .get("pd-forwarded-host")
                .and_then(|v| v.to_str().ok());
            let leader = self.pd.leader.lock().unwrap();
            if forwarded != Some(leader.as_str()) {
                return false;
            }
            self.pd.forwarded.lock().unwrap().push(leader.clone());
            true
        }
    }
    #[tonic::async_trait]
    impl cdcpb::change_data_server::ChangeData for Rpc {
        type EventFeedStream = ReceiverStream<Result<cdcpb::ChangeDataEvent, tonic::Status>>;
        type EventFeedV2Stream = Self::EventFeedStream;
        async fn event_feed(
            &self,
            _: tonic::Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
        ) -> Result<tonic::Response<Self::EventFeedStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("test requires EventFeedV2"))
        }
        async fn event_feed_v2(
            &self,
            request: tonic::Request<tonic::Streaming<cdcpb::ChangeDataRequest>>,
        ) -> Result<tonic::Response<Self::EventFeedV2Stream>, tonic::Status> {
            assert_eq!(
                request.metadata().get("features").unwrap(),
                "stream-multiplexing"
            );
            let mut stream = request.into_inner();
            let requests = self.requests.clone();
            let closed = self.closed.clone();
            tokio::spawn(async move {
                while let Ok(Some(request)) = stream.message().await {
                    if requests.send(request).await.is_err() {
                        break;
                    }
                }
                closed.fetch_add(1, Ordering::SeqCst);
            });
            Ok(tonic::Response::new(ReceiverStream::new(
                self.responses
                    .lock()
                    .await
                    .pop_front()
                    .ok_or_else(|| tonic::Status::unavailable("no fixture stream"))?,
            )))
        }
    }
    pub(crate) struct Wire {
        pub(crate) address: String,
        requests: mpsc::Receiver<cdcpb::ChangeDataRequest>,
        responses: mpsc::Sender<Result<cdcpb::ChangeDataEvent, tonic::Status>>,
        response_streams: Arc<tokio::sync::Mutex<VecDeque<Frames>>>,
        pd: PdState,
        closed: Arc<std::sync::atomic::AtomicUsize>,
        _tasks: JoinSet<()>,
    }
    impl Wire {
        async fn request(&mut self) -> cdcpb::ChangeDataRequest {
            tokio::time::timeout(Duration::from_secs(5), self.requests.recv())
                .await
                .unwrap()
                .unwrap()
        }
        async fn reconnect(
            &mut self,
        ) -> mpsc::Sender<Result<cdcpb::ChangeDataEvent, tonic::Status>> {
            let (tx, rx) = mpsc::channel(8);
            self.response_streams.lock().await.push_back(rx);
            std::mem::replace(&mut self.responses, tx)
        }
    }
    pub(crate) async fn wire() -> Wire {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (accepted, incoming) = mpsc::channel(8);
        let (requests, requests_rx) = mpsc::channel(8);
        let (responses, responses_rx) = mpsc::channel(8);
        let response_streams = Arc::new(tokio::sync::Mutex::new(VecDeque::from([responses_rx])));
        let pd = PdState::default();
        let closed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        *pd.leader.lock().unwrap() = "http://pd-leader:2379".into();
        let mut tasks = JoinSet::new();
        let streams = response_streams.clone();
        let rpc = Rpc {
            requests,
            responses: streams,
            pd: pd.clone(),
            closed: closed.clone(),
        };
        tasks.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // serve_with_incoming leaves TCP_NODELAY to the caller.
                stream.set_nodelay(true).unwrap();
                if accepted
                    .send(Ok::<_, std::io::Error>(stream))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        tasks.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(pdpb::pd_server::PdServer::new(rpc.clone()))
                .add_service(crate::keyspacepb::keyspace_server::KeyspaceServer::new(
                    rpc.clone(),
                ))
                .add_service(
                    cdcpb::change_data_server::ChangeDataServer::new(rpc)
                        .max_encoding_message_size(1 << 28),
                )
                .serve_with_incoming(ReceiverStream::new(incoming))
                .await
                .unwrap();
        });
        Wire {
            address,
            requests: requests_rx,
            responses,
            response_streams,
            pd,
            closed,
            _tasks: tasks,
        }
    }
    #[tokio::test]
    async fn single_pd_seed_allows_slow_discovery_and_channel_setup() {
        let slow = wire().await;
        slow.pd.member_delay_ms.store(850, Ordering::SeqCst);
        let pd = Pd::connect(&format!("http://{}", slow.address))
            .await
            .unwrap();
        assert_eq!(pd.cluster_id, 42);
        // Discovery and the new transport each verified the same PD member.
        assert_eq!(slow.pd.member_calls.load(Ordering::SeqCst), 2);
        assert!(pd.connections.verified_url().await.is_err());
    }

    #[tokio::test]
    async fn slow_pd_seed_yields_to_a_healthy_alternative() {
        let slow = wire().await;
        let healthy = wire().await;
        slow.pd.member_delay_ms.store(850, Ordering::SeqCst);
        let seeds = format!("http://{},http://{}", slow.address, healthy.address);
        let pd = Pd::connect(&seeds).await.unwrap();
        let selected = format!("http://{}/", healthy.address);
        assert_eq!(pd.connections.connected(), Some(selected));
        assert_eq!(slow.pd.member_calls.load(Ordering::SeqCst), 1);
        assert_eq!(healthy.pd.member_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn configured_request_queue_preserves_pending_registrations() {
        const NAME: &str =
            "source::tests::configured_request_queue_preserves_pending_registrations";
        const CHILD: &str = "TICDC_TEST_REQUEST_QUEUE_SIZE";
        let Ok(value) = std::env::var(CHILD) else {
            // The native option is process-local. Isolate each startup value
            // from the other tests instead of mutating a shared configuration.
            for value in ["32", "1", "0", "-7", "3"] {
                let output = tokio::task::spawn_blocking(move || {
                    std::process::Command::new(std::env::current_exe().unwrap())
                        .args([NAME, "--exact", "--nocapture", "--test-threads=1"])
                        .env(CHILD, value)
                        .output()
                        .unwrap()
                })
                .await
                .unwrap();
                assert!(
                    output.status.success(),
                    "queue={value}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(String::from_utf8_lossy(&output.stdout)
                    .contains("test result: ok. 1 passed; 0 failed;"));
            }
            return;
        };
        let file =
            std::env::temp_dir().join(format!("puller-options-{}.toml", uuid::Uuid::new_v4()));
        std::fs::write(
            &file,
            format!("[debug.puller]\npending-region-request-queue-size={value}\n"),
        )
        .unwrap();
        let options = crate::server_options::Options::parse(&[
            "--config".into(),
            file.to_string_lossy().into_owned(),
        ])
        .unwrap()
        .unwrap();
        std::fs::remove_file(file).unwrap();
        options.puller.install().unwrap();
        let capacity = value.parse::<i64>().unwrap().max(1) as usize;
        let mut wire = wire().await;
        let _first_responses = wire.reconnect().await;
        let (mut puller, _sender, root) = isolated().await;
        let (mut peer, _peer_sender, peer_root) = isolated().await;
        for id in 1..=4 {
            puller
                .queue_request(
                    &wire.address,
                    cdcpb::ChangeDataRequest {
                        region_id: id,
                        request_id: id,
                        ..Default::default()
                    },
                )
                .unwrap();
            peer.queue_request(
                &wire.address,
                cdcpb::ChangeDataRequest {
                    region_id: id + 100,
                    request_id: id + 100,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        puller.pump_requests();
        peer.pump_requests();
        let store = &puller.stores[&wire.address];
        let peer_store = &peer.stores[&wire.address];
        let budget = store.budget.clone();
        assert!(Arc::ptr_eq(&budget, &peer_store.budget));
        assert_eq!(store.sender.max_capacity(), capacity);
        assert_eq!(
            store
                .pending
                .iter()
                .map(|request| request.region_id)
                .collect::<Vec<_>>(),
            ((capacity.min(4) + 1) as u64..=4).collect::<Vec<_>>()
        );
        assert_eq!(
            peer_store.pending.len(),
            4 - capacity.saturating_sub(4).min(4)
        );
        assert_eq!(budget.available_permits(), capacity.saturating_sub(8));
        let mut first = Vec::new();
        let mut second = Vec::new();
        for _ in 0..8 {
            let request = wire.request().await;
            assert_eq!(request.region_id, request.request_id);
            if request.region_id < 100 {
                first.push(request.region_id);
            } else {
                second.push(request.region_id);
            }
            puller.pump_requests();
            peer.pump_requests();
        }
        assert_eq!(first, vec![1, 2, 3, 4]);
        assert_eq!(second, vec![101, 102, 103, 104]);
        assert_eq!(budget.available_permits(), capacity);
        assert!(puller.stores[&wire.address].pending.is_empty());
        assert!(peer.stores[&wire.address].pending.is_empty());
        drop(puller);
        drop(peer);
        drop(wire);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(peer_root).unwrap();
    }
    #[tokio::test]
    async fn cancelling_request_stream_releases_queued_store_budget_before_body_drop() {
        let budget = Arc::new(Semaphore::new(2));
        let (sender, receiver) = mpsc::channel(2);
        for id in 1..=2 {
            sender
                .try_send(StoreRequest {
                    request: cdcpb::ChangeDataRequest {
                        region_id: id,
                        ..Default::default()
                    },
                    _queued: budget.clone().try_acquire_owned().unwrap(),
                })
                .unwrap();
        }
        assert_eq!(budget.available_permits(), 0);
        let (close, cancelled) = tokio::sync::oneshot::channel();
        let mut body = Requests {
            receiver: Some(receiver),
            cancelled,
        };
        close.send(()).unwrap();
        assert!(tokio_stream::StreamExt::next(&mut body).await.is_none());
        assert!(body.receiver.is_none());
        assert!(tokio_stream::StreamExt::next(&mut body).await.is_none());
        assert_eq!(budget.available_permits(), 2);
        assert!(sender.is_closed());
    }
    #[tokio::test]
    async fn closed_request_channel_schedules_retry_before_inbound_failure() {
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        let address = "127.0.0.1:20160";
        let subscription = puller.subscriptions.get_mut(&1).unwrap();
        subscription.address = address.into();
        subscription.request.request_id = 1;
        puller.last_request_id = 1;
        let (requests, receiver) = mpsc::channel(1);
        let task = puller._tasks.spawn(std::future::pending());
        puller.stores.insert(
            address.into(),
            StoreConnection {
                sender: requests,
                budget: Arc::new(Semaphore::new(1)),
                pending: VecDeque::new(),
                generation: 1,
                task,
            },
        );
        drop(receiver);

        puller.retry_due().await.unwrap();

        assert!(!puller.stores.contains_key(address));
        let subscription = &puller.subscriptions[&1];
        assert_eq!(subscription.request.request_id, 2);
        assert!(subscription.reload);
        assert!(subscription.retry_at.is_some());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn frontier(puller: &mut Puller, control: &mut crate::worker::Control, expected: u64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if puller.next(control).await.unwrap() == Some(expected) {
                    break;
                }
            }
        })
        .await
        .unwrap();
    }
    fn entries(region: u64, request: u64, rows: Vec<Row>) -> cdcpb::Event {
        cdcpb::Event {
            region_id: region,
            request_id: request,
            event: Some(Event::Entries(Entries { entries: rows })),
        }
    }
    fn initialized() -> Row {
        Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }
    }
    fn committed(key: &[u8], ts: u64, value: &[u8]) -> Row {
        Row {
            r#type: LogType::Committed as i32,
            op_type: 1,
            start_ts: ts - 1,
            commit_ts: ts,
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        }
    }
    fn resolved(region: u64, request: u64, ts: u64) -> cdcpb::Event {
        cdcpb::Event {
            region_id: region,
            request_id: request,
            event: Some(Event::ResolvedTs(ts)),
        }
    }

    fn discovered(id: u64, start: &[u8], end: &[u8], wire: &Wire) -> Subscription {
        Subscription {
            store_id: id,
            region: metapb::Region {
                peers: Vec::new(),
                id,
                start_key: start.to_vec(),
                end_key: end.to_vec(),
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 2,
                }),
            },
            address: wire.address.clone(),
            start: start.to_vec(),
            end: end.to_vec(),
        }
    }
    async fn attach(puller: &mut Puller, wire: &mut Wire, id: u64, start: &[u8], end: &[u8]) {
        let subscription = puller.subscriptions.get_mut(&id).unwrap();
        subscription.address = wire.address.clone();
        subscription.request = cdcpb::ChangeDataRequest {
            region_id: id,
            request_id: id,
            checkpoint_ts: 10,
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            start_key: start.to_vec(),
            end_key: end.to_vec(),
            ..puller.template.clone()
        };
        let request = subscription.request.clone();
        puller.queue_request(&wire.address, request).unwrap();
        puller.pump_requests();
        assert_eq!(wire.request().await.region_id, id);
    }
    async fn send(wire: &Wire, events: Vec<cdcpb::Event>) {
        wire.responses
            .send(Ok(cdcpb::ChangeDataEvent {
                events,
                resolved_ts: None,
            }))
            .await
            .unwrap();
    }
    fn region_error(id: u64, request_id: u64, error: cdcpb::Error) -> cdcpb::Event {
        cdcpb::Event {
            region_id: id,
            request_id,
            event: Some(Event::Error(error)),
        }
    }
    async fn registration(
        wire: &mut Wire,
        puller: &mut Puller,
        control: &mut crate::worker::Control,
    ) -> cdcpb::ChangeDataRequest {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                while let Ok(request) = wire.requests.try_recv() {
                    if request.register.is_some() {
                        return request;
                    }
                    assert!(request.deregister.is_some());
                }
                puller.next(control).await.unwrap();
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_blocked_parallel_child_never_renews_its_obsolete_root_gc_point() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let (_parent_stop, mut parent) = crate::worker::Control::new(String::new());
        let (_child_stop, mut child) = crate::worker::Control::new(String::new());
        child.sql_writer.child = true;
        // The child still holds its launch-time root while the coordinator
        // has committed an earlier prefix and GC has progressed past it.
        tokio::time::sleep(Duration::from_millis(10_010)).await;
        parent.maintain(&mut pd, "parallel-gc", 40).await.unwrap();
        wire.pd.gc_actual.store(35, Ordering::SeqCst);
        child.maintain(&mut pd, "parallel-gc", 10).await.unwrap();
        assert_eq!(*wire.pd.gc_points.lock().unwrap(), [39]);
    }

    #[tokio::test]
    async fn tso_refreshes_the_forwarded_leader_without_bypassing_the_configured_endpoint() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        assert_eq!(pd.tso().await.unwrap(), (1, 2));
        *wire.pd.leader.lock().unwrap() = "http://next-pd-leader:2379".into();
        assert_eq!(pd.tso().await.unwrap(), (1, 2));
        assert_eq!(
            *wire.pd.forwarded.lock().unwrap(),
            ["http://pd-leader:2379", "http://next-pd-leader:2379"]
        );
    }

    #[tokio::test]
    async fn span_lookups_are_bounded_and_coalesce_a_shared_region() {
        let wire = wire().await;
        *wire.pd.topology.lock().await = vec![discovered(1, b"r000", b"r040", &wire)];
        let gate = Arc::new(tokio::sync::Notify::new());
        *wire.pd.lookup_gate.lock().await = Some(gate.clone());
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let spans = (0..40)
            .map(|i| {
                (
                    format!("r{i:03}").into_bytes(),
                    format!("r{:03}", i + 1).into_bytes(),
                )
            })
            .collect::<Vec<_>>();
        let lookup = tokio::spawn(async move { pd.regions_for_spans(&spans).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while wire.pd.lookup_calls.load(Ordering::SeqCst) < 16 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(wire.pd.lookup_calls.load(Ordering::SeqCst), 16);
        *wire.pd.lookup_gate.lock().await = None;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !lookup.is_finished() {
                gate.notify_waiters();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let regions = lookup.await.unwrap().unwrap();
        assert_eq!(wire.pd.lookup_calls.load(Ordering::SeqCst), 40);
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].start, b"r000");
        assert_eq!(regions[0].end, b"r040");
    }

    fn extension_table(id: i64) -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut info = job["binlog"]["TableInfo"].clone();
        info["id"] = id.into();
        Table::from_value(&info, "test", &format!("t{id}")).unwrap()
    }

    #[test]
    fn split_keeps_outer_bounds_and_counts_each_parent_separately() {
        let tables = [extension_table(1), extension_table(2)];
        let spans = tables.each_ref().map(|t| t.spans().remove(0));
        let mut regions = Vec::new();
        let mut expected = Vec::new();
        for ((start, end), count) in spans.iter().zip([5_u8, 2]) {
            let mut keys = vec![start.clone()];
            for n in 1..count {
                let mut key = start.clone();
                key.push(n);
                keys.push(key);
            }
            keys.push(end.clone());
            for pair in keys.windows(2) {
                regions.push(Subscription {
                    store_id: 0,
                    region: Default::default(),
                    address: String::new(),
                    start: pair[0].clone(),
                    end: pair[1].clone(),
                });
            }
            for i in (0..usize::from(count)).step_by(2) {
                expected.push((keys[i].clone(), keys[(i + 2).min(count.into())].clone()));
            }
        }
        regions.reverse();
        let mut config = puller_options::Split {
            enabled: true,
            region_threshold: 3,
            region_count_per_span: 2,
        };
        let tables = tables.each_ref();
        let plan =
            |config| span_split::Subscriptions::new(&tables, None, &regions, None, config).unwrap();
        let children = plan(config);
        assert_eq!(children.bounds(), expected);
        assert!(children.child_request(&spans[0].0).is_some());
        assert!(children.child_request(&spans[1].0).is_none());
        config.enabled = false;
        assert_eq!(plan(config).bounds(), spans);
    }

    #[test]
    fn subscription_identity_follows_physical_keys_and_old_value_interests() {
        let table = extension_table(1);
        let mut renamed = table.clone();
        renamed.db = "renamed_db".into();
        renamed.name = "renamed_table".into();
        renamed.qualified = "`renamed_db`.`renamed_table`".into();
        renamed.fingerprint.push_str("changed columns");
        assert!(same_subscriptions(std::slice::from_ref(&table), &[renamed]));
        for change in 0..5 {
            let mut changed = table.clone();
            match change {
                0 => changed.id += 1,
                1 => changed.physical.push(2),
                2 => changed.filtered_data = !changed.filtered_data,
                3 => changed.deferred_validation = !changed.deferred_validation,
                _ => changed.integer = !changed.integer,
            }
            assert!(!same_subscriptions(
                std::slice::from_ref(&table),
                &[changed]
            ));
        }
        assert!(!same_subscriptions(&[table], &[]));
        assert!(same_subscriptions(&[], &[]));
    }

    #[tokio::test]
    async fn logical_spans_in_one_region_keep_independent_rows_frontiers_and_retry_bounds() {
        let mut wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let table = extension_table(1);
        let key = |n| [table.prefix.clone(), vec![n]].concat();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&key(5));
        let left_span = Span {
            table_id: 1,
            start: start.clone(),
            end: middle.clone(),
        };
        let right_span = Span {
            table_id: 1,
            start: middle.clone(),
            end: end.clone(),
        };
        *wire.pd.topology.lock().await = vec![discovered(7, &start, &end, &wire)];
        let root = std::env::temp_dir().join(format!("cdc-logical-{}", uuid::Uuid::new_v4()));
        let (_left_stop, mut left_control) = crate::worker::Control::new(String::new());
        let (_right_stop, mut right_control) = crate::worker::Control::new(String::new());
        left_control.sorter_dir = root.join("left");
        right_control.sorter_dir = root.join("right");
        // A pending acknowledged prefix is ahead of the root. Both children
        // must subscribe from it, including after physical topology changes.
        left_control.recovery.positions.entry(1).or_default().ts = 20;
        right_control.recovery = left_control.recovery.clone();
        let mut left = Puller::connect_selection(
            &mut pd,
            &[&table],
            10,
            true,
            "logical",
            &left_control,
            Some(left_span.clone()),
        )
        .await
        .unwrap();
        let first = wire.request().await;
        assert_eq!((first.region_id, first.checkpoint_ts), (7, 20));
        assert_eq!((&first.start_key, &first.end_key), (&start, &middle));
        let left_sender = wire.reconnect().await;
        let mut right = Puller::connect_selection(
            &mut pd,
            &[&table],
            10,
            true,
            "logical",
            &right_control,
            Some(right_span.clone()),
        )
        .await
        .unwrap();
        let second = wire.request().await;
        assert_eq!((second.region_id, second.checkpoint_ts), (7, 20));
        assert_eq!((&second.start_key, &second.end_key), (&middle, &end));
        assert!(!left.can_extend() && !right.can_prefetch());
        let message = |events| cdcpb::ChangeDataEvent {
            events,
            resolved_ts: None,
        };
        left_sender
            .send(Ok(message(vec![
                entries(
                    7,
                    first.request_id,
                    vec![
                        committed(&key(1), 25, b"left"),
                        committed(&key(5), 25, b"outside-left"),
                        initialized(),
                    ],
                ),
                resolved(7, first.request_id, 40),
            ])))
            .await
            .unwrap();
        send(
            &wire,
            vec![
                entries(
                    7,
                    second.request_id,
                    vec![
                        committed(&key(1), 25, b"outside-right"),
                        committed(&key(5), 25, b"right"),
                        initialized(),
                    ],
                ),
                resolved(7, second.request_id, 30),
            ],
        )
        .await;
        frontier(&mut left, &mut left_control, 40).await;
        frontier(&mut right, &mut right_control, 30).await;
        let rows = left.pipeline.store.batch(25, &[], None).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| &r.key).collect::<Vec<_>>(),
            vec![&key(1)]
        );
        let rows = right.pipeline.store.batch(25, &[], None).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| &r.key).collect::<Vec<_>>(),
            vec![&key(5)]
        );
        left.pipeline.acknowledge(35).await.unwrap();
        assert_eq!(right.pipeline.checkpoint, 10);
        assert!(left
            .pipeline
            .store
            .batch(25, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            right
                .pipeline
                .store
                .batch(25, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );

        // PD now returns a replacement region covering both logical spans.
        // Refreshing only the left stream must retain its logical upper bound
        // and leave the right stream's request, frontier and rows untouched.
        *wire.pd.topology.lock().await = vec![discovered(8, &start, &end, &wire)];
        left_sender
            .send(Ok(message(vec![region_error(
                7,
                first.request_id,
                cdcpb::Error {
                    epoch_not_match: Some(vec![]),
                    ..Default::default()
                },
            )])))
            .await
            .unwrap();
        let replacement = registration(&mut wire, &mut left, &mut left_control).await;
        assert_eq!((replacement.region_id, replacement.checkpoint_ts), (8, 40));
        assert_eq!(
            (&replacement.start_key, &replacement.end_key),
            (&start, &middle)
        );
        assert_eq!(right.subscriptions[&7].request, second);
        assert_eq!(right.pipeline.frontier(), 30);
        left_sender
            .send(Ok(message(vec![
                entries(
                    8,
                    replacement.request_id,
                    vec![
                        committed(&key(2), 45, b"after-refresh"),
                        committed(&key(5), 45, b"still-outside"),
                        initialized(),
                    ],
                ),
                resolved(8, replacement.request_id, 50),
            ])))
            .await
            .unwrap();
        frontier(&mut left, &mut left_control, 50).await;
        assert_eq!(
            left.pipeline.store.batch(45, &[], None).await.unwrap()[0].key,
            key(2)
        );
        assert_eq!(
            left.pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(left);
        // Dropping one logical owner must not close its sibling's stream.
        send(&wire, vec![resolved(7, second.request_id, 55)]).await;
        frontier(&mut right, &mut right_control, 55).await;
        drop(right);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn adding_a_disjoint_table_retains_rows_2pc_and_the_old_subscription() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        *wire.pd.topology.lock().await = vec![
            discovered(1, &a.0, &a.1, &wire),
            discovered(2, &b.0, &b.1, &wire),
        ];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.table_replicating_ts.insert(1, 123);
        control.recovery.positions.entry(2).or_default().ts = 40;
        puller.set_tables(&[&old], 10, &control);
        puller.last_request_id = 1;
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        let mut pending_key = old.prefix.clone();
        pending_key.push(1);
        let mut retained_key = old.prefix.clone();
        retained_key.push(2);
        let mut new_key = new.prefix.clone();
        new_key.push(1);
        let prewrite = Row {
            r#type: LogType::Prewrite as i32,
            op_type: 1,
            start_ts: 65,
            key: pending_key.clone(),
            value: b"old-2pc".to_vec(),
            ..Default::default()
        };
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![
                        prewrite,
                        committed(&retained_key, 31, b"retained"),
                        initialized(),
                    ],
                ),
                resolved(1, 1, 60),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 60).await;
        puller.pipeline.acknowledge(20).await.unwrap();
        assert!(puller
            .extend(&[&old, &new], 20, &[], &mut control)
            .await
            .unwrap());
        let request = wire.request().await;
        assert_eq!((request.region_id, request.checkpoint_ts), (2, 40));
        assert_eq!(puller.subscriptions[&1].request.request_id, 1);
        assert_eq!(puller.pipeline.region_resolved(1).unwrap(), 60);
        assert_eq!(puller.pipeline.frontier(), 20);
        assert_eq!(puller.pipeline.checkpoint, 20);
        assert_eq!(control.table_replicating_ts[&1], 123);
        assert!(control.table_replicating_ts.contains_key(&2));
        assert_eq!(wire.closed.load(Ordering::SeqCst), 0);
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 65,
                        commit_ts: 75,
                        key: pending_key,
                        ..Default::default()
                    }],
                ),
                entries(
                    2,
                    request.request_id,
                    vec![
                        Row {
                            r#type: LogType::Commit as i32,
                            start_ts: 44,
                            commit_ts: 45,
                            key: new_key.clone(),
                            ..Default::default()
                        },
                        Row {
                            r#type: LogType::Prewrite as i32,
                            op_type: 1,
                            start_ts: 44,
                            key: new_key,
                            value: b"new-2pc".to_vec(),
                            ..Default::default()
                        },
                        initialized(),
                    ],
                ),
                resolved(1, 1, 90),
                resolved(2, request.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        for (ts, value) in [
            (31, b"retained".as_slice()),
            (45, b"new-2pc".as_slice()),
            (75, b"old-2pc".as_slice()),
        ] {
            let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, value);
        }
        assert!(!puller.extend(&[&new], 20, &[], &mut control).await.unwrap());
        puller.pipeline.acknowledge(90).await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn future_create_ranges_hold_the_birth_barrier_and_activate_without_resubscribing() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let future = extension_table(3);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        let c = future.spans().remove(0);
        *wire.pd.topology.lock().await = vec![
            discovered(1, &a.0, &a.1, &wire),
            discovered(2, &b.0, &b.1, &wire),
            discovered(3, &c.0, &c.1, &wire),
        ];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        puller.set_tables(&[&old], 10, &control);
        puller.last_request_id = 1;
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        send(
            &wire,
            vec![entries(1, 1, vec![initialized()]), resolved(1, 1, 90)],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        puller.pipeline.acknowledge(20).await.unwrap();
        assert!(puller
            .extend(&[&old, &new], 20, &[(future.clone(), 70)], &mut control)
            .await
            .unwrap());
        let r2 = wire.request().await;
        let r3 = wire.request().await;
        assert_eq!((r2.region_id, r2.checkpoint_ts), (2, 20));
        assert_eq!((r3.region_id, r3.checkpoint_ts), (3, 70));
        assert_eq!(puller.pipeline.frontier(), 20);
        assert!(!control.table_replicating_ts.contains_key(&3));
        assert!(!puller.can_prefetch());
        let mut key = future.prefix.clone();
        key.push(1);
        send(
            &wire,
            vec![
                entries(2, r2.request_id, vec![initialized()]),
                resolved(2, r2.request_id, 90),
                entries(3, r3.request_id, vec![committed(&key, 85, b"future-row")]),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        assert_eq!(puller.pipeline.region_resolved(3).unwrap(), 70);
        assert!(puller.pipeline.store.first(70).await.unwrap().is_none());
        puller.pipeline.acknowledge(70).await.unwrap();
        assert!(puller
            .extend(&[&old, &new, &future], 70, &[], &mut control)
            .await
            .unwrap());
        assert!(puller.future.is_empty());
        assert!(puller.can_prefetch());
        assert!(control.table_replicating_ts.contains_key(&3));
        assert_eq!(puller.subscriptions[&3].request.request_id, r3.request_id);
        assert!(wire.requests.try_recv().is_err());
        assert_eq!(puller.pipeline.frontier(), 70);
        send(
            &wire,
            vec![
                entries(3, r3.request_id, vec![initialized()]),
                resolved(3, r3.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        let rows = puller.pipeline.store.batch(85, &[], None).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, b"future-row");
        assert_eq!(wire.closed.load(Ordering::SeqCst), 0);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn adding_a_table_in_an_active_region_leaves_the_puller_unchanged() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let old = extension_table(1);
        let new = extension_table(2);
        let a = old.spans().remove(0);
        let b = new.spans().remove(0);
        *wire.pd.topology.lock().await = vec![discovered(1, &a.0, &b.1, &wire)];
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        puller.set_tables(&[&old], 10, &control);
        attach(&mut puller, &mut wire, 1, &a.0, &a.1).await;
        assert!(!puller
            .extend(&[&old, &new], 10, &[], &mut control)
            .await
            .unwrap());
        assert_eq!(puller.spans, vec![a]);
        assert_eq!(puller.subscriptions.len(), 1);
        assert_eq!(puller.pipeline.checkpoint, 10);
        assert!(!control.table_replicating_ts.contains_key(&2));
        assert!(wire.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn range_lookup_rejects_an_overlapping_snapshot_during_split_or_merge() {
        let wire = wire().await;
        *wire.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &wire),
            discovered(2, b"r5", b"rz", &wire),
        ];
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        let error = pd
            .regions_for_spans(&[(b"r0".to_vec(), b"rz".to_vec())])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("overlapping regions"));
    }

    #[tokio::test]
    async fn gc_registration_reads_and_release_forward_to_the_current_leader() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        pd.protect("unit", 10).await.unwrap();
        *wire.pd.leader.lock().unwrap() = "http://next-pd-leader:2379".into();
        pd.release("unit").await.unwrap();
        assert_eq!(
            *wire.pd.forwarded.lock().unwrap(),
            [
                "http://pd-leader:2379",
                "http://pd-leader:2379",
                "http://next-pd-leader:2379"
            ]
        );
    }

    #[tokio::test]
    async fn gc_admission_rejects_service_or_actual_points_at_the_checkpoint_after_registration() {
        let wire = wire().await;
        let mut pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        for runtime in [false, true] {
            if runtime {
                pd = pd.for_runtime();
            }
            for service in [true, false] {
                wire.pd.gc_service_actual.store(0, Ordering::SeqCst);
                wire.pd.gc_actual.store(0, Ordering::SeqCst);
                for floor in [9, 10, 11] {
                    if service {
                        wire.pd.gc_service_actual.store(floor, Ordering::SeqCst);
                    } else {
                        wire.pd.gc_actual.store(floor, Ordering::SeqCst);
                    }
                    let result = pd.protect("boundary", 10).await;
                    if floor < 10 {
                        result.unwrap();
                    } else {
                        let error = result.unwrap_err();
                        if runtime {
                            assert!(error.is::<crate::catalog::SnapshotLostByGc>());
                        } else {
                            assert!(error.is::<BeforeGc>());
                        }
                    }
                }
            }
        }
        assert_eq!(*wire.pd.gc_points.lock().unwrap(), [9; 12]);
    }

    #[tokio::test]
    async fn split_and_merge_preserve_overlap_frontiers_committed_rows_and_disjoint_2pc() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
        puller.pd = Pd::connect(&format!("http://{}", wire.address))
            .await
            .unwrap();
        puller.spans = vec![(b"r0".to_vec(), b"rz".to_vec())];
        puller.template.extra_op = 1;
        attach(&mut puller, &mut wire, 1, b"r0", b"r9").await;
        attach(&mut puller, &mut wire, 2, b"r9", b"rz").await;
        let peer_prewrite = Row {
            r#type: LogType::Prewrite as i32,
            op_type: 1,
            start_ts: 31,
            key: b"r9-peer".to_vec(),
            value: b"healthy-2pc".to_vec(),
            ..Default::default()
        };
        send(
            &wire,
            vec![
                entries(
                    1,
                    1,
                    vec![committed(b"r1-retained", 22, b"retained"), initialized()],
                ),
                entries(2, 2, vec![peer_prewrite, initialized()]),
                resolved(1, 1, 25),
                resolved(2, 2, 30),
            ],
        )
        .await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        frontier(&mut puller, &mut control, 25).await;

        *wire.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r5", &wire),
            discovered(3, b"r5", b"r9", &wire),
            discovered(2, b"r9", b"rz", &wire),
        ];
        let previous_members = wire.pd.member_calls.load(Ordering::SeqCst);
        wire.pd.unavailable.store(true, Ordering::SeqCst);
        send(
            &wire,
            vec![
                region_error(
                    1,
                    1,
                    cdcpb::Error {
                        epoch_not_match: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(1, 1, vec![committed(b"r1-stale", 47, b"must-ignore")]),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                puller.next(&mut control).await.unwrap();
                if wire.pd.member_calls.load(Ordering::SeqCst) > previous_members
                    && puller.refresh_tasks.is_empty()
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(puller.subscriptions[&1].reload);
        send(
            &wire,
            vec![
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 31,
                        commit_ts: 35,
                        key: b"r9-peer".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(2, 2, 60),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while puller
                .pipeline
                .store
                .batch(35, &[], None)
                .await
                .unwrap()
                .is_empty()
            {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(puller.pipeline.frontier(), 25);
        wire.pd.unavailable.store(false, Ordering::SeqCst);
        let first = registration(&mut wire, &mut puller, &mut control).await;
        let second = registration(&mut wire, &mut puller, &mut control).await;
        assert_eq!((first.region_id, second.region_id), (1, 3));
        assert_eq!((first.checkpoint_ts, second.checkpoint_ts), (25, 25));
        assert_eq!(first.region_epoch.as_ref().unwrap().version, 2);
        assert_eq!((first.extra_op, second.extra_op), (1, 1));
        assert_eq!(puller.subscriptions[&2].request.request_id, 2);
        send(
            &wire,
            vec![
                entries(
                    1,
                    first.request_id,
                    vec![committed(b"r1-new", 45, b"new"), initialized()],
                ),
                resolved(1, first.request_id, 50),
            ],
        )
        .await;
        // The other split child has not initialized, so its inherited frontier
        // still prevents half a transaction from escaping.
        frontier(&mut puller, &mut control, 25).await;
        send(
            &wire,
            vec![
                entries(3, second.request_id, vec![initialized()]),
                resolved(3, second.request_id, 40),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 40).await;

        *wire.pd.topology.lock().await = vec![
            discovered(4, b"r0", b"r9", &wire),
            discovered(2, b"r9", b"rz", &wire),
        ];
        send(
            &wire,
            vec![
                region_error(
                    3,
                    second.request_id,
                    cdcpb::Error {
                        region_not_found: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Prewrite as i32,
                        op_type: 1,
                        start_ts: 61,
                        key: b"r9-next".to_vec(),
                        value: b"survives-merge".to_vec(),
                        ..Default::default()
                    }],
                ),
            ],
        )
        .await;
        let merged = registration(&mut wire, &mut puller, &mut control).await;
        assert_eq!(merged.region_id, 4);
        assert_eq!(merged.checkpoint_ts, 40); // min(left=50, right=40)
        assert_eq!(
            (merged.start_key.as_slice(), merged.end_key.as_slice()),
            (b"r0".as_slice(), b"r9".as_slice())
        );
        assert_eq!(
            puller.subscriptions.keys().copied().collect::<Vec<_>>(),
            [2, 4]
        );
        assert!(puller.pipeline.region_resolved(1).is_err());
        send(
            &wire,
            vec![
                region_error(
                    1,
                    first.request_id,
                    cdcpb::Error {
                        compatibility: Some(vec![]),
                        ..Default::default()
                    },
                ),
                entries(
                    3,
                    second.request_id,
                    vec![committed(b"r6-stale", 47, b"must-ignore")],
                ),
                entries(
                    4,
                    merged.request_id,
                    vec![committed(b"r1-new", 45, b"new"), initialized()],
                ),
                entries(
                    2,
                    2,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 61,
                        commit_ts: 65,
                        key: b"r9-next".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(4, merged.request_id, 70),
                resolved(2, 2, 70),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        for (ts, value) in [
            (22, b"retained".as_slice()),
            (35, b"healthy-2pc".as_slice()),
            (45, b"new".as_slice()),
            (65, b"survives-merge".as_slice()),
        ] {
            let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, value);
        }
        assert!(puller
            .pipeline
            .store
            .batch(47, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert!(wire.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn reconnect_and_leader_move_preserve_peers_and_ignore_retired_connections() {
        let mut healthy = wire().await;
        let mut affected = wire().await;
        let (mut puller, sender, root) = with_regions(&[1, 2]).await;
        puller.pd = Pd::connect(&format!("http://{}", healthy.address))
            .await
            .unwrap();
        puller.spans = vec![(b"r0".to_vec(), b"rz".to_vec())];
        attach(&mut puller, &mut healthy, 1, b"r0", b"r9").await;
        attach(&mut puller, &mut affected, 2, b"r9", b"rz").await;
        *healthy.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &healthy),
            discovered(2, b"r9", b"rz", &affected),
        ];
        send(
            &healthy,
            vec![
                entries(
                    1,
                    1,
                    vec![
                        initialized(),
                        Row {
                            r#type: LogType::Prewrite as i32,
                            op_type: 1,
                            start_ts: 31,
                            key: b"r1-peer".to_vec(),
                            value: b"uninterrupted".to_vec(),
                            ..Default::default()
                        },
                    ],
                ),
                resolved(1, 1, 30),
            ],
        )
        .await;
        send(
            &affected,
            vec![
                entries(
                    2,
                    2,
                    vec![committed(b"r9-retained", 22, b"retained"), initialized()],
                ),
                resolved(2, 2, 25),
            ],
        )
        .await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        frontier(&mut puller, &mut control, 25).await;
        let healthy_generation = puller.stores[&healthy.address].generation;
        let old_generation = puller.stores[&affected.address].generation;
        let gate = Arc::new(tokio::sync::Notify::new());
        *healthy.pd.lookup_gate.lock().await = Some(gate.clone());
        let old = affected.reconnect().await;
        old.send(Err(tonic::Status::unavailable("connection reset")))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while healthy.pd.lookup_calls.load(Ordering::SeqCst) == 0 {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        send(
            &healthy,
            vec![
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 31,
                        commit_ts: 35,
                        key: b"r1-peer".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(1, 1, 70),
            ],
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while puller
                .pipeline
                .store
                .batch(35, &[], None)
                .await
                .unwrap()
                .is_empty()
            {
                puller.next(&mut control).await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(puller.refresh_tasks.len(), 1); // PD lookup remains blocked.
        assert_eq!(
            puller.stores[&healthy.address].generation,
            healthy_generation
        );
        assert!(healthy.requests.try_recv().is_err());
        *healthy.pd.lookup_gate.lock().await = None;
        gate.notify_waiters();
        let retry = registration(&mut affected, &mut puller, &mut control).await;
        assert_eq!(retry.region_id, 2);
        assert_eq!(retry.checkpoint_ts, 25);
        let new_generation = puller.stores[&affected.address].generation;
        assert!(new_generation > old_generation);
        sender
            .send(Err(StoreFailure {
                address: affected.address.clone(),
                generation: old_generation,
                error: anyhow::anyhow!("delayed failure from retired stream"),
            }
            .into()))
            .await
            .unwrap();
        send(
            &affected,
            vec![
                entries(2, 2, vec![committed(b"r9-stale", 45, b"must-ignore")]),
                entries(2, retry.request_id, vec![initialized()]),
                resolved(2, retry.request_id, 70),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 70).await;
        assert_eq!(puller.stores[&affected.address].generation, new_generation);
        assert_eq!(
            puller.pipeline.store.batch(22, &[], None).await.unwrap()[0].value,
            b"retained"
        );
        assert_eq!(
            puller.pipeline.store.batch(35, &[], None).await.unwrap()[0].value,
            b"uninterrupted"
        );
        assert!(puller
            .pipeline
            .store
            .batch(45, &[], None)
            .await
            .unwrap()
            .is_empty());
        assert!(healthy.requests.try_recv().is_err());
        assert!(affected.requests.try_recv().is_err());
        assert!(puller
            .subscriptions
            .values()
            .all(|s| !s.reload && s.retry_at.is_none()));

        // Move region 2 onto the already healthy connection. Only its old
        // request is retired; region 1 keeps its in-flight half of a transaction.
        *healthy.pd.topology.lock().await = vec![
            discovered(1, b"r0", b"r9", &healthy),
            discovered(2, b"r9", b"rz", &healthy),
        ];
        send(
            &healthy,
            vec![entries(
                1,
                1,
                vec![Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    start_ts: 71,
                    key: b"r1-move".to_vec(),
                    value: b"peer-half".to_vec(),
                    ..Default::default()
                }],
            )],
        )
        .await;
        send(
            &affected,
            vec![region_error(
                2,
                retry.request_id,
                cdcpb::Error {
                    not_leader: Some(vec![]),
                    ..Default::default()
                },
            )],
        )
        .await;
        let moved = registration(&mut healthy, &mut puller, &mut control).await;
        assert_eq!((moved.region_id, moved.checkpoint_ts), (2, 70));
        assert_eq!(puller.stores.len(), 1);
        assert_eq!(
            puller.stores[&healthy.address].generation,
            healthy_generation
        );
        assert_eq!(puller.subscriptions[&1].request.request_id, 1);
        send(
            &healthy,
            vec![
                entries(2, retry.request_id, vec![initialized()]),
                entries(
                    2,
                    moved.request_id,
                    vec![committed(b"r9-move", 75, b"moved-half"), initialized()],
                ),
                entries(
                    1,
                    1,
                    vec![Row {
                        r#type: LogType::Commit as i32,
                        start_ts: 71,
                        commit_ts: 75,
                        key: b"r1-move".to_vec(),
                        ..Default::default()
                    }],
                ),
                resolved(1, 1, 90),
                resolved(2, moved.request_id, 90),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 90).await;
        let transaction = puller.pipeline.store.batch(75, &[], None).await.unwrap();
        assert_eq!(transaction.len(), 2);
        assert_eq!(transaction[0].value, b"peer-half");
        assert_eq!(transaction[1].value, b"moved-half");
        assert!(healthy.requests.try_recv().is_err());
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn forced_reconnect_closes_the_wire_even_while_an_oversized_frame_owns_the_queue_budget()
    {
        let mut wire = wire().await;
        let (requests, requests_rx) = mpsc::channel(1);
        requests
            .send(cdcpb::ChangeDataRequest {
                region_id: 1,
                request_id: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let stats = Arc::new(crate::sorter::Stats::default());
        let limit = Arc::new(Semaphore::new(1 << 20));
        let raw_pause = Arc::new(tokio::sync::Mutex::new(None));
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: raw_pause.clone(),
            limit: limit.clone(),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (sender, mut receiver) = mpsc::channel(1);
        let (reconnect, reconnect_requested) = tokio::sync::oneshot::channel();
        let address = wire.address.clone();
        let receive = tokio::spawn(async move {
            receive_with_reconnect(
                address,
                requests_rx,
                sender,
                flow,
                Default::default(),
                async { Some(async move { reconnect_requested.await.unwrap() }) },
            )
            .await
        });
        assert_eq!(wire.request().await.request_id, 1);
        let frame = cdcpb::ChangeDataEvent {
            events: vec![entries(
                1,
                1,
                vec![committed(b"r-row", 20, &vec![0x5a; 2 << 20])],
            )],
            resolved_ts: None,
        };
        wire.responses.send(Ok(frame.clone())).await.unwrap();
        let held = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("timed out waiting for the first oversized frame")
            .expect("CDC receiver closed before admitting the first oversized frame")
            .unwrap();
        assert_eq!(limit.available_permits(), 0);
        let charged = stats.queued_bytes.load(Ordering::Relaxed);
        wire.responses.send(Ok(frame)).await.unwrap();
        // Admission holds this lock while the second frame waits for permits.
        tokio::time::timeout(Duration::from_secs(5), async {
            while raw_pause.try_lock().is_ok() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the second oversized frame did not reach queue admission");
        reconnect.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), receive)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("inject force reconnect"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while wire.closed.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), charged);
        assert!(receiver.try_recv().is_err());
        drop(held);
        assert_eq!(limit.available_permits(), 1 << 20);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop(requests);
    }

    #[tokio::test]
    async fn v2_transport_receives_a_frame_larger_than_64_mib_with_bounded_queue_charging() {
        let mut wire = wire().await;
        let (requests, requests_rx) = mpsc::channel(1);
        requests
            .send(cdcpb::ChangeDataRequest {
                region_id: 1,
                request_id: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let stats = Arc::new(crate::sorter::Stats::default());
        let limit = Arc::new(Semaphore::new(1 << 20));
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: limit.clone(),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (responses, mut responses_rx) = mpsc::channel(1);
        let receive = tokio::spawn(receive(
            wire.address.clone(),
            requests_rx,
            responses,
            flow,
            Default::default(),
        ));
        assert_eq!(wire.request().await.region_id, 1);
        let size = 65 << 20;
        let row = Row {
            value: vec![0x5a; size],
            ..Default::default()
        };
        wire.responses
            .send(Ok(cdcpb::ChangeDataEvent {
                events: vec![entries(1, 1, vec![row])],
                resolved_ts: None,
            }))
            .await
            .unwrap();
        // Let the transport report its own 30-second read timeout first.
        let received =
            match tokio::time::timeout(Duration::from_secs(35), responses_rx.recv()).await {
                Ok(Some(received)) => received.unwrap(),
                Ok(None) => panic!(
                    "CDC receiver exited before delivering the 65 MiB frame: {:?}",
                    receive.await
                ),
                Err(_) => panic!("timed out waiting for the 65 MiB frame"),
            };
        let Some(Event::Entries(rows)) = &received.message.events[0].event else {
            panic!("missing rows")
        };
        assert_eq!(rows.entries[0].value.len(), size);
        assert_eq!(rows.entries[0].value[0], 0x5a);
        assert!(stats.queued_bytes.load(Ordering::Relaxed) >= size as u64);
        assert_eq!(limit.available_permits(), 0);
        drop(received);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(limit.available_permits(), 1 << 20);
    }

    #[tokio::test]
    async fn direct_collector_drop_retires_only_affected_request_and_replays_all_data_paths() {
        for mode in 0..3 {
            let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
            for id in [1, 2] {
                puller
                    .subscriptions
                    .get_mut(&id)
                    .unwrap()
                    .request
                    .request_id = id;
            }
            let (_stop, control) = crate::worker::Control::new(String::new());
            let peer_prewrite = Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 31,
                key: b"r-peer-inflight".to_vec(),
                value: b"peer-value".to_vec(),
                old_value: b"peer-old".to_vec(),
                ..Default::default()
            };
            let mut affected = vec![committed(b"r-retained", 22, b"retained")];
            if mode != 2 {
                affected.push(initialized());
            }
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(
                                1,
                                1,
                                vec![
                                    initialized(),
                                    committed(b"r-peer", 20, b"healthy"),
                                    peer_prewrite,
                                ],
                            ),
                            entries(2, 2, affected),
                            resolved(1, 1, 30),
                            resolved(2, 2, 25),
                        ],
                        resolved_ts: None,
                    },
                    &control,
                    || std::future::ready(true),
                )
                .await
                .unwrap();
            let mut dropped = if mode == 0 {
                vec![committed(b"r-dropped", 40, b"recovered")]
            } else {
                let prewrite = Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    start_ts: 32,
                    key: b"r-dropped".to_vec(),
                    value: b"recovered".to_vec(),
                    ..Default::default()
                };
                let commit = Row {
                    r#type: LogType::Commit as i32,
                    start_ts: 32,
                    commit_ts: 40,
                    key: b"r-dropped".to_vec(),
                    ..Default::default()
                };
                if mode == 1 {
                    vec![prewrite, commit]
                } else {
                    vec![commit, prewrite, initialized()]
                }
            };
            dropped.push(committed(b"r-stale-tail", 45, b"must-ignore"));
            let calls = std::cell::Cell::new(0);
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(2, 2, dropped),
                            entries(2, 2, vec![committed(b"r-stale-event", 46, b"must-ignore")]),
                            cdcpb::Event {
                                region_id: 2,
                                request_id: 2,
                                event: Some(Event::Error(cdcpb::Error {
                                    compatibility: Some(vec![]),
                                    ..Default::default()
                                })),
                            },
                            entries(
                                1,
                                1,
                                vec![Row {
                                    r#type: LogType::Commit as i32,
                                    start_ts: 31,
                                    commit_ts: 35,
                                    key: b"r-peer-inflight".to_vec(),
                                    ..Default::default()
                                }],
                            ),
                            resolved(1, 1, 45),
                        ],
                        resolved_ts: Some(cdcpb::ResolvedTs {
                            regions: vec![2],
                            ts: 100,
                            request_id: 2,
                        }),
                    },
                    &control,
                    || {
                        calls.set(calls.get() + 1);
                        std::future::ready(calls.get() != 1)
                    },
                )
                .await
                .unwrap();
            let resume = if mode == 2 { 10 } else { 25 };
            assert_eq!(calls.get(), 2);
            assert_eq!(puller.subscriptions[&2].request.request_id, 3);
            assert_eq!(puller.subscriptions[&2].request.checkpoint_ts, resume);
            assert!(puller.subscriptions[&2].retry_at.is_some());
            assert_eq!(puller.subscriptions[&1].request.request_id, 1);
            assert!(puller.subscriptions[&1].retry_at.is_none());
            assert_eq!(puller.pipeline.frontier(), resume);
            assert_eq!(puller.pipeline.checkpoint, 10);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                3
            );
            let peer = puller.pipeline.store.batch(35, &[], None).await.unwrap();
            assert_eq!(peer[0].value, b"peer-value");
            assert_eq!(peer[0].old_value, b"peer-old");
            puller
                .collect_message(
                    cdcpb::ChangeDataEvent {
                        events: vec![
                            entries(
                                2,
                                3,
                                vec![
                                    committed(b"r-retained", 22, b"retained"),
                                    committed(b"r-dropped", 40, b"recovered"),
                                    initialized(),
                                ],
                            ),
                            resolved(2, 3, 40),
                        ],
                        resolved_ts: None,
                    },
                    &control,
                    || std::future::ready(true),
                )
                .await
                .unwrap();
            assert_eq!(puller.pipeline.frontier(), 40);
            assert_eq!(puller.pipeline.checkpoint, 10);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                4
            );
            assert_eq!(
                puller.pipeline.store.batch(40, &[], None).await.unwrap()[0].value,
                b"recovered"
            );
            assert!(puller
                .pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .is_empty());
            assert!(puller
                .pipeline
                .store
                .batch(46, &[], None)
                .await
                .unwrap()
                .is_empty());
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn event_service_raw_producer_does_not_apply_collector_drop() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.source_collector = false;
        puller
            .collect_message(
                cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            0,
                            vec![committed(b"r-data", 20, b"value"), initialized()],
                        ),
                        resolved(1, 0, 30),
                    ],
                    resolved_ts: None,
                },
                &control,
                || -> std::future::Ready<bool> {
                    panic!("raw producer invoked collector admission")
                },
            )
            .await
            .unwrap();
        assert_eq!(puller.pipeline.frontier(), 30);
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(20, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn remote_collector_rows_are_not_dropped_again_in_the_local_pipeline() {
        let (mut puller, _sender, root) = isolated().await;
        puller.source_ranges.insert(
            Span {
                table_id: 7,
                start: b"r".to_vec(),
                end: b"s".to_vec(),
            },
            1,
        );
        let (_stop, control) = crate::worker::Control::new(String::new());
        puller
            .collect_message(
                cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            0,
                            vec![committed(b"r-data", 20, b"value"), initialized()],
                        ),
                        resolved(1, 0, 30),
                    ],
                    resolved_ts: None,
                },
                &control,
                || -> std::future::Ready<bool> { panic!("remote row reached a second collector") },
            )
            .await
            .unwrap();
        assert_eq!(puller.pipeline.frontier(), 30);
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(20, &[], None)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn not_leader_uses_a_known_peer_once_and_fences_the_old_request() {
        use prost::Message;
        let mut first = wire().await;
        let mut second = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
        attach(&mut puller, &mut first, 1, b"r", b"s").await;
        attach(&mut puller, &mut second, 2, b"s", b"t").await;
        let peers = vec![
            metapb::Peer {
                id: 11,
                store_id: 1,
            },
            metapb::Peer {
                id: 22,
                store_id: 2,
            },
        ];
        for id in [1, 2] {
            puller.subscriptions.get_mut(&id).unwrap().route =
                region_retry::Route::new(id, peers.clone());
        }
        let error = |region_id, id, store_id| cdcpb::Error {
            not_leader: Some(
                region_retry::NotLeader {
                    region_id,
                    leader: Some(metapb::Peer { id, store_id }),
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        };
        let change = error(1, 22, 2);
        for invalid in [
            error(2, 22, 2),
            error(1, 22, 3),
            error(1, 21, 2),
            error(1, 11, 1),
            cdcpb::Error {
                epoch_not_match: Some(vec![]),
                ..change.clone()
            },
            cdcpb::Error {
                not_leader: Some(vec![0x80]),
                ..Default::default()
            },
        ] {
            assert!(puller.leader_hint(1, &invalid).is_none());
        }
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        send(
            &first,
            vec![entries(1, 1, vec![initialized()]), resolved(1, 1, 23)],
        )
        .await;
        send(
            &second,
            vec![entries(2, 2, vec![initialized()]), resolved(2, 2, 23)],
        )
        .await;
        frontier(&mut puller, &mut control, 23).await;
        send(&first, vec![region_error(1, 1, change)]).await;
        // A maintenance tick or a data frame can complete next_or_wake
        // before the redirected request arrives on the second stream.
        let request = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let mut resumed = None;
                puller
                    .next_or_wake(&mut control, async {
                        resumed = Some(second.request().await);
                    })
                    .await
                    .unwrap()
                    .unwrap();
                if let Some(request) = resumed {
                    break request;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            (request.region_id, request.request_id, request.checkpoint_ts),
            (1, 3, 23)
        );
        assert_eq!(request.start_key, b"r");
        assert_eq!(request.end_key, b"s");
        assert!(first.request().await.deregister.is_some());
        assert!(!puller.current_request(1, 1));
        assert!(puller.refresh_tasks.is_empty());
        // Until INITIALIZED, even a valid redirect must fall back to PD.
        let back = error(1, 11, 1);
        assert!(puller.leader_hint(1, &back).is_none());
        send(&first, vec![resolved(1, 1, 1000)]).await;
        send(
            &second,
            vec![
                entries(1, 3, vec![initialized()]),
                resolved(1, 3, 30),
                resolved(2, 2, 40),
            ],
        )
        .await;
        frontier(&mut puller, &mut control, 30).await;
        assert_eq!(puller.pipeline.region_resolved(1).unwrap(), 30);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn busy_retry_wakes_before_maintenance_and_ignores_a_stale_lookup() {
        let mut wire = wire().await;
        let (mut puller, _sender, root) = with_regions(&[1]).await;
        attach(&mut puller, &mut wire, 1, b"r", b"s").await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let now = tokio::time::Instant::now();
        let tick = Duration::from_secs(30);
        puller.tick = tokio::time::interval_at(now + tick, tick);
        let error = cdcpb::Error {
            server_is_busy: Some(vec![16, 150, 1]), // 150 ms
            ..Default::default()
        };
        send(&wire, vec![region_error(1, 1, error)]).await;
        let mut retry = None;
        let wake = async {
            while let Some(request) = wire.requests.recv().await {
                if request.register.is_some() {
                    retry = Some(request);
                    break;
                }
            }
        };
        tokio::time::timeout(
            Duration::from_secs(3),
            puller.next_or_wake(&mut control, wake),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(now.elapsed() >= Duration::from_millis(150));
        let retry = retry.unwrap();
        assert_eq!((retry.request_id, retry.checkpoint_ts), (2, 10));
        assert_eq!(puller.retries.next, None);
        // An earlier PD refresh must not replace the newer pending generation.
        puller.pipeline.store.begin().await.unwrap();
        puller
            .schedule_retry(1, true, Duration::from_secs(60))
            .await
            .unwrap();
        puller.pipeline.store.finish().await.unwrap();
        let at = puller.subscriptions[&1].retry_at.unwrap();
        puller
            .finish_refresh(BTreeSet::from([1]), Ok(vec![]))
            .await
            .unwrap();
        assert_eq!(puller.retries.next, Some(at));
        assert_eq!(puller.subscriptions[&1].request.request_id, 3);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn region_retry_preserves_peer_2pc_and_pending_rows_and_fences_old_request_ids() {
        for was_initialized in [false, true] {
            let mut wire = wire().await;
            let (mut puller, _old_sender, root) = with_regions(&[1, 2]).await;
            for id in [1, 2] {
                let subscription = puller.subscriptions.get_mut(&id).unwrap();
                subscription.request.request_id = id;
                subscription.request.register = Some(cdcpb::change_data_request::Register {});
                subscription.address = wire.address.clone();
                let request = subscription.request.clone();
                puller.queue_request(&wire.address, request).unwrap();
            }
            puller.pump_requests();
            assert_eq!(wire.request().await.region_id, 1);
            assert_eq!(wire.request().await.region_id, 2);
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            let peer_prewrite = Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 31,
                key: b"r-peer-inflight".to_vec(),
                value: b"peer-value".to_vec(),
                ..Default::default()
            };
            let mut affected_rows = vec![committed(b"r-retained", 22, b"retained")];
            if was_initialized {
                affected_rows.push(initialized());
            }
            affected_rows.push(Row {
                r#type: LogType::Prewrite as i32,
                op_type: 1,
                start_ts: 25,
                key: b"r-replayed".to_vec(),
                value: b"old-generation".to_vec(),
                ..Default::default()
            });
            if !was_initialized {
                // A commit buffered before INITIALIZED must be discarded on retry.
                affected_rows.push(Row {
                    r#type: LogType::Commit as i32,
                    start_ts: 26,
                    commit_ts: 27,
                    key: b"r-unmatched-old-commit".to_vec(),
                    ..Default::default()
                });
                affected_rows.push(Row {
                    r#type: LogType::Rollback as i32,
                    start_ts: 25,
                    key: b"r-replayed".to_vec(),
                    ..Default::default()
                });
            }
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        entries(
                            1,
                            1,
                            vec![
                                initialized(),
                                committed(b"r-peer", 20, b"healthy"),
                                peer_prewrite,
                            ],
                        ),
                        entries(2, 2, affected_rows),
                        resolved(1, 1, 30),
                        resolved(2, 2, 25),
                    ],
                    resolved_ts: None,
                }))
                .await
                .unwrap();
            let resume = if was_initialized { 25 } else { 10 };
            frontier(&mut puller, &mut control, resume).await;
            let error = if was_initialized {
                cdcpb::Error {
                    congested: Some(vec![]),
                    ..Default::default()
                }
            } else {
                cdcpb::Error {
                    server_is_busy: Some(vec![]),
                    ..Default::default()
                }
            };
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        cdcpb::Event {
                            region_id: 2,
                            request_id: 2,
                            event: Some(Event::Error(error)),
                        },
                        entries(2, 2, vec![committed(b"r-stale", 45, b"must-ignore")]),
                        entries(
                            1,
                            1,
                            vec![Row {
                                r#type: LogType::Commit as i32,
                                start_ts: 31,
                                commit_ts: 35,
                                key: b"r-peer-inflight".to_vec(),
                                ..Default::default()
                            }],
                        ),
                    ],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![2],
                        ts: 100,
                        request_id: 2,
                    }),
                }))
                .await
                .unwrap();
            let retry = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    puller.next(&mut control).await.unwrap();
                    if let Ok(request) = wire.requests.try_recv() {
                        if request.register.is_some() {
                            break request;
                        }
                        assert_eq!(request.request_id, 2);
                        assert!(request.deregister.is_some());
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(retry.region_id, 2);
            assert_eq!(retry.checkpoint_ts, resume);
            assert_eq!(retry.request_id, 3);
            assert_eq!(puller.pipeline.frontier(), resume);
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                3
            );
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![
                        // Delayed old INITIALIZED/error/rows/resolved must all be ignored.
                        entries(2, 2, vec![initialized()]),
                        cdcpb::Event {
                            region_id: 2,
                            request_id: 2,
                            event: Some(Event::Error(cdcpb::Error {
                                compatibility: Some(vec![]),
                                ..Default::default()
                            })),
                        },
                        entries(
                            2,
                            3,
                            vec![
                                committed(b"r-retained", 22, b"retained"),
                                committed(b"r-replayed", 40, b"new-generation"),
                                initialized(),
                            ],
                        ),
                    ],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![2],
                        ts: 50,
                        request_id: 3,
                    }),
                }))
                .await
                .unwrap();
            frontier(&mut puller, &mut control, 30).await;
            wire.responses
                .send(Ok(cdcpb::ChangeDataEvent {
                    events: vec![resolved(1, 1, 50)],
                    resolved_ts: None,
                }))
                .await
                .unwrap();
            frontier(&mut puller, &mut control, 50).await;
            for (ts, expected) in [
                (20, b"healthy".as_slice()),
                (22, b"retained".as_slice()),
                (35, b"peer-value".as_slice()),
                (40, b"new-generation".as_slice()),
            ] {
                let rows = puller.pipeline.store.batch(ts, &[], None).await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].value, expected);
            }
            assert!(puller
                .pipeline
                .store
                .batch(45, &[], None)
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .stats
                    .pending_rows
                    .load(Ordering::Relaxed),
                4
            );
            assert!(wire.requests.try_recv().is_err());
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn a_current_request_protocol_error_still_fails_the_subscription() {
        let (mut puller, sender, root) = isolated().await;
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        puller
            .pipeline
            .store
            .stats
            .queued_bytes
            .store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        request_id: 0,
                        event: Some(Event::Error(cdcpb::Error {
                            compatibility: Some(vec![]),
                            congested: Some(vec![]),
                            ..Default::default()
                        })),
                    }],
                    resolved_ts: None,
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: puller.pipeline.store.stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let error = loop {
            if let Err(error) = puller.next(&mut control).await {
                break error;
            }
        };
        assert!(error.to_string().contains("TiKV region 1"));
        assert_eq!(puller.subscriptions[&1].request.request_id, 0);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn isolated() -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        with_regions(&[1]).await
    }
    async fn with_regions(
        ids: &[u64],
    ) -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        with_regions_at(ids, 10, None).await
    }
    async fn with_regions_at(
        ids: &[u64],
        checkpoint: u64,
        feed: Option<&str>,
    ) -> (Puller, mpsc::Sender<Result<Received>>, std::path::PathBuf) {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let root = std::env::temp_dir().join(format!("cdc-frame-{id}"));
        let pipeline = Pipeline::new(
            ids.iter().copied(),
            checkpoint,
            feed.unwrap_or(&id),
            &root,
            Default::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let (sender, receiver) = mpsc::channel(8);
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: pipeline.store.stats.clone(),
        };
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let pd = Pd {
            tls: Default::default(),
            gc_client: gc::Client::new(channel.clone()),
            gc_legacy: false,
            client: PdClient::new(channel.clone()),
            keyspace_client: crate::keyspacepb::keyspace_client::KeyspaceClient::new(
                channel.clone(),
            ),
            keyspace: None,
            cluster_id: 42,
            metadata_store: crate::metadata_visibility::Store::shared(42, channel),
            connections: endpoints::Connections::unconnected_test(42, "http://127.0.0.1:1"),
            url: "http://127.0.0.1:1".into(),
            gc_scope: None,
            runtime_gc: false,
            gc_ttl: gc_compat::TTL,
            gc_cleaned: BTreeMap::new(),
            gc_metric_owner: None,
        };
        let puller = Puller {
            collector: None,
            source_ranges: SourceRanges::default(),
            cached_through: 0,
            retired_span_through: 0,
            coverage: resume::Coverage::default(),
            user_tables: false,
            observed: false,
            starts: Vec::new(),
            future: Vec::new(),
            pipeline,
            pd,
            receiver,
            sender: sender.clone(),
            flow,
            _tasks: JoinSet::new(),
            retries: region_retry::Retries::default(),
            refresh_tasks: JoinSet::new(),
            prefixes: RecordPrefixes {
                width: 1,
                keys: [b"r".to_vec()].into(),
            },
            lock_resolver: locks::background::Background::default(),
            puller_spans: None,
            data_prefixes: Vec::new(),
            storage_window: None,
            spans: vec![(b"r".to_vec(), b"s".to_vec())],
            span: None,
            tick: tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_millis(1),
                Duration::from_millis(1),
            ),
            subscriptions: ids
                .iter()
                .map(|id| {
                    (
                        *id,
                        ActiveSubscription {
                            route: Default::default(),
                            request: cdcpb::ChangeDataRequest {
                                region_id: *id,
                                checkpoint_ts: checkpoint,
                                ..Default::default()
                            },
                            address: String::new(),
                            retry_at: None,
                            reload: false,
                        },
                    )
                })
                .collect(),
            last_request_id: ids.iter().copied().max().unwrap_or(0),
            stores: BTreeMap::new(),
            template: cdcpb::ChangeDataRequest {
                register: Some(cdcpb::change_data_request::Register {}),
                ..Default::default()
            },
            last_store_generation: 0,
            members: None,
            metrics_subscription: None,
        };
        (puller, sender, root)
    }

    #[tokio::test]
    async fn independently_resolved_source_ranges_require_complete_geometry() {
        let (mut puller, _sender, root) = with_regions(&[1, 2, 3]).await;
        let span = |start, end| Span {
            table_id: 7,
            start: vec![start],
            end: vec![end],
        };
        puller.source_ranges = [
            (span(1, 3), 1),
            (span(3, 5), 2),
            (
                Span {
                    table_id: 8,
                    ..span(1, 5)
                },
                3,
            ),
        ]
        .into_iter()
        .collect();
        for id in [1, 2, 3] {
            puller
                .pipeline
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        puller.pipeline.resolve(&[1], 80);
        puller.pipeline.resolve(&[2], 30);
        puller.pipeline.resolve(&[3], 20);
        assert_eq!(puller.pipeline.frontier(), 20);
        assert_eq!(puller.span_frontier(&span(1, 3)).unwrap(), 80);
        assert_eq!(puller.span_frontier(&span(3, 5)).unwrap(), 30);
        assert_eq!(puller.span_frontier(&span(1, 5)).unwrap(), 30);
        assert!(puller.span_frontier(&span(0, 5)).is_err());
        assert!(puller.span_frontier(&span(1, 6)).is_err());
        assert!(puller.acknowledge_span(&span(1, 3), 81).await.is_err());
        puller.acknowledge_span(&span(1, 3), 80).await.unwrap();
        assert_eq!(puller.pipeline.checkpoint, 10);
        // The earlier outer subscription still overlaps the request after
        // the nested range ends. It must continue to limit the frontier.
        puller.source_ranges.insert(span(0, 6), 3);
        assert_eq!(puller.span_frontier(&span(5, 6)).unwrap(), 20);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn target_waits_for_every_region_and_includes_only_transactions_through_the_boundary() {
        let (mut puller, _sender, root) = with_regions(&[1, 2]).await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.target_ts = 20;
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(
                1,
                Row {
                    r#type: LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for ts in [19, 20, 21] {
            puller
                .pipeline
                .push(
                    1,
                    Row {
                        r#type: LogType::Committed as i32,
                        op_type: 1,
                        start_ts: 11,
                        commit_ts: ts,
                        key: vec![b'r', ts as u8],
                        value: vec![1],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        puller.pipeline.resolve(&[1, 2], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(10));
        assert!(control.check_finished(10).is_ok());
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(
                2,
                Row {
                    r#type: LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        puller.pipeline.resolve(&[2], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(20));
        for ts in [19, 20] {
            assert_eq!(puller.pipeline.store.first(20).await.unwrap(), Some(ts));
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .batch(ts, &[], None)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            puller.pipeline.acknowledge(ts).await.unwrap();
        }
        assert!(control
            .check_finished(20)
            .unwrap_err()
            .is::<crate::worker::Finished>());
        assert_eq!(puller.pipeline.store.first(20).await.unwrap(), None);
        assert_eq!(puller.pipeline.store.first(30).await.unwrap(), Some(21));
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ordered_delivery_wakes_only_for_complete_commits_but_publishes_idle_ranges() {
        verify_delivery_wakeup(true, false).await;
    }

    #[tokio::test]
    async fn span_delivery_wakes_on_complete_data_without_waiting_for_idle_ticks() {
        verify_delivery_wakeup(false, false).await;
    }

    #[tokio::test]
    async fn broker_delivery_wakes_on_ready_rows_but_not_idle_progress() {
        verify_delivery_wakeup(false, true).await;
    }

    async fn verify_delivery_wakeup(ordered: bool, broker: bool) {
        for producer in [true, false] {
            let (mut puller, sender, root) = with_regions(&[1, 2]).await;
            puller.tick.reset_after(Duration::from_secs(60));
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            control.ordered_transactions = ordered;
            control.broker_sink = broker && !producer;
            control.span_sinks = !ordered && !broker && !producer;
            control.source_collector = !producer;
            // At 15 there is no ready row. The remote producer must still
            // unblock its peers. The maintainer should wait for both ranges.
            for events in [
                vec![
                    entries(1, 0, vec![initialized(), committed(b"ra", 20, b"a")]),
                    entries(2, 0, vec![initialized()]),
                    resolved(1, 0, 30),
                    resolved(2, 0, 15),
                ],
                vec![
                    entries(2, 0, vec![committed(b"rb", 20, b"b")]),
                    resolved(2, 0, 25),
                ],
            ] {
                sender
                    .send(Ok(Received {
                        interval: None,
                        delivery: None,
                        _batch_charges: Vec::new(),
                        message: cdcpb::ChangeDataEvent {
                            events,
                            resolved_ts: None,
                        },
                        _charge: puller
                            .flow
                            .raw_charge(1, std::future::ready(false))
                            .await
                            .unwrap(),
                    }))
                    .await
                    .unwrap();
            }
            let next = tokio::time::timeout(Duration::from_secs(3), puller.next(&mut control))
                .await
                .expect("delivery cannot depend on a maintenance tick")
                .unwrap();
            if producer {
                assert_eq!(next, Some(15));
                puller.pipeline.acknowledge(15).await.unwrap();
                frontier(&mut puller, &mut control, 25).await;
            } else {
                assert_eq!(next, Some(25));
            }
            let rows = puller.pipeline.store.batch(20, &[], None).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(puller.flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn span_collector_drains_ready_frames_without_waiting_or_skipping_the_tail() {
        let (mut puller, _sender, root) = isolated().await;
        puller.tick.reset_after(Duration::from_secs(60));
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.source_collector = true;
        control.span_sinks = true;
        control.low_latency = true;
        let (queue, receiver) = collector::Controller::new(&[1], 10, 1 << 20);
        puller.collector = Some(receiver);
        let generation = queue.generation(1);
        for ts in 11..=28 {
            let mut rows = vec![committed(b"ra", ts, b"value")];
            if ts == 11 {
                rows.insert(0, initialized());
            }
            queue
                .enqueue(
                    1,
                    generation,
                    Received {
                        interval: None,
                        delivery: None,
                        _batch_charges: Vec::new(),
                        message: cdcpb::ChangeDataEvent {
                            events: vec![entries(1, 0, rows), resolved(1, 0, ts)],
                            resolved_ts: None,
                        },
                        _charge: puller
                            .flow
                            .raw_charge(1, std::future::ready(false))
                            .await
                            .unwrap(),
                    },
                )
                .await;
        }
        // Each collector batch contains one frame. Yield after the bounded
        // prefix, then deliver the last two without waiting for another tick.
        for ts in [26, 28] {
            let next = tokio::time::timeout(Duration::from_secs(3), puller.next(&mut control))
                .await
                .expect("ready prefix stalled")
                .unwrap();
            assert_eq!(next, Some(ts));
            assert_eq!(queue.cursor(1), (generation, ts));
            assert_eq!(puller.pipeline.checkpoint, 10);
        }
        for ts in 11..=28 {
            assert_eq!(
                puller
                    .pipeline
                    .store
                    .batch(ts, &[], None)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
        assert_eq!(puller.flow.stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn idle_frontier_returns_without_cancelling_a_sorter_operation() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        let result = tokio::time::timeout(Duration::from_secs(2), puller.next(&mut control))
            .await
            .expect("idle polling must yield so callers can renew GC protection");
        assert_eq!(result.unwrap(), Some(10));
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_due_idle_tick_yields_only_after_the_complete_received_frame_commits() {
        let (mut puller, sender, root) = isolated().await;
        let stats = puller.pipeline.store.stats.clone();
        let mut rows = vec![Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }];
        for id in 0..1024u64 {
            let mut key = b"r".to_vec();
            key.extend_from_slice(&id.to_be_bytes());
            rows.push(Row {
                r#type: LogType::Committed as i32,
                op_type: 1,
                start_ts: 11,
                commit_ts: 20,
                key,
                value: vec![1],
                ..Default::default()
            });
        }
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        stats.queued_bytes.store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        event: Some(Event::Entries(Entries { entries: rows })),
                        ..Default::default()
                    }],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![1],
                        ts: 30,
                        ..Default::default()
                    }),
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        // The 1 ms tick must leave the frame intact until its sorter batch commits.
        loop {
            if puller.next(&mut control).await.unwrap() == Some(30) {
                break;
            }
        }
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1024);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(puller.pipeline.frontier(), 30);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(30).await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(30));
        drop(sender);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn a_sink_completion_yields_only_after_the_complete_received_frame_commits() {
        let (mut puller, sender, root) = isolated().await;
        let stats = puller.pipeline.store.stats.clone();
        let mut rows = vec![Row {
            r#type: LogType::Initialized as i32,
            ..Default::default()
        }];
        for id in 0..1024u64 {
            let mut key = b"r".to_vec();
            key.extend_from_slice(&id.to_be_bytes());
            rows.push(Row {
                r#type: LogType::Committed as i32,
                op_type: 1,
                start_ts: 11,
                commit_ts: 20,
                key,
                value: vec![1],
                ..Default::default()
            });
        }
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        stats.queued_bytes.store(1, Ordering::Relaxed);
        sender
            .send(Ok(Received {
                interval: None,
                delivery: None,
                _batch_charges: Vec::new(),
                message: cdcpb::ChangeDataEvent {
                    events: vec![cdcpb::Event {
                        region_id: 1,
                        event: Some(Event::Entries(Entries { entries: rows })),
                        ..Default::default()
                    }],
                    resolved_ts: Some(cdcpb::ResolvedTs {
                        regions: vec![1],
                        ts: 30,
                        ..Default::default()
                    }),
                },
                _charge: Charge {
                    _permit: permit,
                    bytes: 1,
                    stats: stats.clone(),
                },
            }))
            .await
            .unwrap();
        let (_stop, mut control) = crate::worker::Control::new("mysql://root@127.0.0.1:1".into());
        puller.tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        // The wake becomes ready on its second poll: after receiving the
        // frame, while the caller may still be waiting on the sorter batch.
        let mut polled = false;
        let wake = std::future::poll_fn(|cx| {
            if polled {
                std::task::Poll::Ready(())
            } else {
                polled = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        });
        let frontier = tokio::time::timeout(
            Duration::from_secs(5),
            puller.next_or_wake(&mut control, wake),
        )
        .await
        .expect("sink completion must not wait for the 60 second idle tick")
        .unwrap();
        assert_eq!(frontier, Some(30));
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1024);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(puller.pipeline.frontier(), 30);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(30).await.unwrap();
        assert_eq!(
            puller
                .next_or_wake(&mut control, std::future::ready(()))
                .await
                .unwrap(),
            Some(30)
        );
        drop(sender);
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn sink_completion_wakes_an_idle_source_without_losing_a_cancelled_join() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move { receive.await.unwrap() });
        let mut completed = None;
        puller.tick = tokio::time::interval(Duration::from_secs(60));
        assert_eq!(
            puller
                .next_or_wake(&mut control, async {
                    completed = tasks.join_next().await;
                })
                .await
                .unwrap(),
            Some(10),
        );
        assert!(completed.is_none());
        assert_eq!(tasks.len(), 1);
        send.send(42).unwrap();
        let frontier = tokio::time::timeout(
            Duration::from_secs(2),
            puller.next_or_wake(&mut control, async {
                completed = tasks.join_next().await;
            }),
        )
        .await
        .expect("completed writer must wake before the next 60 second tick")
        .unwrap();
        assert_eq!(frontier, Some(10));
        assert_eq!(completed.unwrap().unwrap(), 42);
        assert!(tasks.is_empty());
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ordinary_parallel_input_observes_completed_writers_before_the_source_tick() {
        let (mut puller, _sender, root) = isolated().await;
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            receive.await.unwrap();
            Ok((vec![20, 30], 7))
        });
        let mut completed = None;
        puller.tick = tokio::time::interval(Duration::from_secs(60));
        assert_eq!(
            crate::sql_parallel::receive(
                &mut puller,
                &mut control,
                &mut tasks,
                &mut completed,
                false
            )
            .await
            .unwrap(),
            Some(10)
        );
        assert!(completed.is_none());
        assert_eq!(tasks.len(), 1);
        send.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                crate::sql_parallel::receive(
                    &mut puller,
                    &mut control,
                    &mut tasks,
                    &mut completed,
                    false,
                ),
            )
            .await
            .expect("ordinary parallel writer must wake before the 60 second source tick")
            .unwrap(),
            Some(10)
        );
        assert_eq!(
            completed.take().unwrap().unwrap().unwrap(),
            (vec![20, 30], 7)
        );
        assert!(tasks.is_empty());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                crate::sql_parallel::receive(
                    &mut puller,
                    &mut control,
                    &mut tasks,
                    &mut completed,
                    false,
                ),
            )
            .await
            .is_err(),
            "an empty writer set must not spin an idle source"
        );
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                crate::sql_parallel::receive(
                    &mut puller,
                    &mut control,
                    &mut tasks,
                    &mut completed,
                    true,
                ),
            )
            .await
            .expect("resolved backlog must wake before the source tick")
            .unwrap(),
            Some(10),
        );
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.store.finish().await.unwrap();
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn storage_windows_retain_rows_until_timer_quota_or_ddl_without_delaying_cancellation() {
        let (mut puller, _sender, root) = isolated().await;
        let (stop, mut control) = crate::worker::Control::new(String::new());
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        puller.data_prefixes = vec![prefix.clone()];
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1024));
        let mut key = prefix;
        key.extend_from_slice(&1u64.to_be_bytes());
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.push(1, initialized()).await.unwrap();
        puller
            .pipeline
            .push(1, committed(&key, 20, b"value"))
            .await
            .unwrap();
        puller.pipeline.resolve(&[1], 30);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(10));
        assert_eq!(puller.pipeline.store.first(30).await.unwrap(), Some(20));
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1));
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(30));
        assert_eq!(puller.pipeline.checkpoint, 10);
        puller.storage_window = Some(crate::storage::Window::new(
            Duration::from_millis(100),
            1024,
        ));
        puller.tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(60),
            Duration::from_secs(60),
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), puller.next(&mut control))
                .await
                .unwrap()
                .unwrap(),
            Some(30)
        );
        assert_eq!(puller.pipeline.checkpoint, 10);
        puller.pipeline.acknowledge(30).await.unwrap();
        puller.storage_window = Some(crate::storage::Window::new(Duration::from_secs(60), 1024));
        puller.tick = tokio::time::interval(Duration::from_millis(1));
        let mut ddl = vec![b't'];
        ddl.extend_from_slice(&(999u64 ^ (1 << 63)).to_be_bytes());
        ddl.extend_from_slice(b"_r");
        ddl.extend_from_slice(&1u64.to_be_bytes());
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(1, committed(&ddl, 40, b"ddl"))
            .await
            .unwrap();
        puller.pipeline.resolve(&[1], 50);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(50));
        assert_eq!(puller.pipeline.checkpoint, 30);
        // A new feed can initially subscribe only to mysql.tidb_ddl_job.
        // Its first CREATE must bypass the DML timer too.
        puller.data_prefixes.clear();
        assert_eq!(puller.next(&mut control).await.unwrap(), Some(50));
        stop.send(true).unwrap();
        assert_eq!(puller.next(&mut control).await.unwrap(), None);
        assert_eq!(puller.pipeline.store.first(50).await.unwrap(), Some(40));
        drop(puller);
        std::fs::remove_dir_all(root).unwrap();
    }

    mod cached_ddl_pump_test {
        //! Exercise the real pump with committed sorter input and a ready error frame.
        use super::*;
        use anyhow::{ensure, Context};
        use serde_json::{json, Value};
        use sqlx::Connection;

        const PROBE: &str = "cached DDL pump consumed the next source message";

        fn job_row(jobs: &crate::codec::Table, db: &str, id: u64, ts: u64) -> Row {
            let job = json!({"id":id,"type":1,"state":4,"schema_id":id,"schema_name":db,
        "query":format!("CREATE DATABASE `{db}`"),
        "binlog":{"DBInfo":{"id":id,"db_name":{"O":db,"L":db}}}});
            let bytes = serde_json::to_vec(&job).unwrap();
            let mut value = vec![128, 0, 1, 0, 0, 0, 5];
            value.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
            value.extend_from_slice(&bytes);
            let mut key = jobs.prefix.clone();
            key.extend_from_slice(&id.to_be_bytes());
            Row {
                r#type: LogType::Committed as i32,
                op_type: 1,
                start_ts: ts - 1,
                commit_ts: ts,
                key,
                value,
                ..Default::default()
            }
        }

        #[tokio::test]
        #[ignore = "requires disposable CACHED_DDL_PUMP_TEST_TARGET and bootstrapped CACHED_DDL_PUMP_TEST_PD"]
        async fn cached_ddl_pump_reads_committed_prefix_before_waiting_for_source(
        ) -> anyhow::Result<()> {
            let target = std::env::var("CACHED_DDL_PUMP_TEST_TARGET")?;
            let endpoint = std::env::var("CACHED_DDL_PUMP_TEST_PD")?;
            let (failed, _) = tokio::sync::watch::channel(false);
            let token = uuid::Uuid::new_v4().simple().to_string();
            let mut presence = crate::presence::Presence::register(
                &endpoint,
                &format!("cached-pump-{token}"),
                "127.0.0.1:1",
                failed,
            )
            .await?;
            ensure!(presence.try_lead().await?, "test coordinator did not lead");
            let root = presence.authority().context("missing test owner")?;
            let mut pd = Pd::connect(&endpoint).await?;
            let mut down = crate::sql_sink::connect(&target).await?;
            crate::worker::metadata(&mut down).await?;
            let mut results = Vec::new();
            for incomplete in [false, true] {
                let feed = format!("{}:managed:{token}:cached-{incomplete}", pd.cluster_id);
                let parent = root
                    .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
                    .await?;
                let (physical, logical) = pd.tso().await?;
                let checkpoint = (physical as u64) << 18 | logical as u64;
                let ddl_ts = checkpoint + 20;
                let complete = checkpoint + 30;
                let wanted = format!("cached_pump_{token}");
                let filter = crate::filter::Spec {
                    rules: vec![format!("{wanted}.*")],
                    case_sensitive: false,
                };
                let catalog = crate::catalog::Catalog {
                    catalog_version: 1,
                    filter: filter.clone(),
                    force_replicate: false,
                    table_route: Default::default(),
                    next_key: 1,
                    tables: vec![],
                    views: vec![],
                };
                sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                    .bind(&feed)
                    .bind(checkpoint)
                    .bind(serde_json::to_string(&catalog)?)
                    .execute(&mut down)
                    .await?;
                crate::sql_session::claim(&mut down, Some(&parent), &feed, Some(pd.cluster_id))
                    .await?;
                let mut schema: Value = serde_json::from_str(include_str!(
                    "../../../tests/fixtures/add-column-job.json"
                ))?;
                schema = schema["binlog"]["TableInfo"].clone();
                schema["id"] = json!(100001);
                schema["cols"][1]["name"]["O"] = json!("job_meta");
                schema["cols"][1]["id"] = json!(5);
                let jobs = crate::codec::Table::from_value(&schema, "mysql", "tidb_ddl_job")?;
                let (mut puller, sender, directory) =
                    super::with_regions_at(&[1, 2], checkpoint, Some(&feed)).await;
                puller.pd = pd.clone();
                puller.tick = tokio::time::interval_at(
                    tokio::time::Instant::now() + Duration::from_secs(3600),
                    Duration::from_secs(3600),
                );
                let (start, end) = jobs.spans()[0].clone();
                puller.source_ranges = [
                    (
                        Span {
                            table_id: jobs.id,
                            start,
                            end,
                        },
                        1,
                    ),
                    (
                        Span {
                            table_id: 7,
                            start: b"r".to_vec(),
                            end: b"s".to_vec(),
                        },
                        2,
                    ),
                ]
                .into_iter()
                .collect();
                puller.pipeline.store.begin().await?;
                for id in [1, 2] {
                    puller
                        .pipeline
                        .push(
                            id,
                            Row {
                                r#type: LogType::Initialized as i32,
                                ..Default::default()
                            },
                        )
                        .await?;
                }
                puller
                    .pipeline
                    .push(
                        1,
                        job_row(&jobs, "unselected_cached_schema", 11, checkpoint + 12),
                    )
                    .await?;
                puller
                    .pipeline
                    .push(1, job_row(&jobs, &wanted, 12, ddl_ts))
                    .await?;
                puller.pipeline.resolve(&[1], complete);
                let global = if incomplete {
                    checkpoint + 10
                } else {
                    complete
                };
                puller.pipeline.resolve(&[2], global);
                puller.pipeline.store.finish().await?;
                sender
                    .send(Err(anyhow::anyhow!(PROBE)))
                    .await
                    .map_err(|_| anyhow::anyhow!("source probe channel closed"))?;
                let mut config = crate::worker::Config::from_env()?;
                config.authority = Some(parent.clone());
                config.gc_revision = None; // No desired or retired table actors in this empty catalog.
                let progress = crate::server::SqlProgress::for_test_feed(&feed);
                config.sql_progress = Some(progress.clone());
                config.pd = endpoint.clone();
                config.downstream = format!(
                    "{target}{}worker-count=1",
                    if target.contains('?') { '&' } else { '?' }
                );
                config.span_sinks = true;
                config.region_split = None;
                config.mq = None;
                let (_stop, mut control) = crate::worker::Control::new(config.upstream.clone());
                control.configure(&config);
                control.publish_checkpoint(checkpoint);
                let result = crate::span_sink::pump(
                    &config,
                    &feed,
                    &catalog,
                    &jobs,
                    &filter.compile()?,
                    &mut crate::database_names::Names::default(),
                    &mut puller,
                    &mut down,
                    &mut pd,
                    &mut control,
                )
                .await;
                let outcome=async {
            if incomplete {
                let error=result.err().context("DDL crossed an incomplete source frontier")?;
                ensure!(error.to_string().contains(PROBE),"wrong partial-frontier outcome: {error:#}");
                ensure!(puller.pipeline.checkpoint==global,"partial frontier was not the only published prefix");
            } else {
                let end=result.context("committed DDL forced an unnecessary source receive")?;
                ensure!(end==Some(complete),"wrong completed source frontier");
                ensure!(puller.pipeline.checkpoint==ddl_ts-1,"root crossed the DDL boundary");
                let pending=puller.receiver.try_recv().context("cached DDL consumed the ready source probe")?;
                ensure!(pending.err().is_some_and(|e|e.to_string().contains(PROBE)),"ready source probe changed");
            }
            let reported = control.stats.sink_checkpoint_ts.load(std::sync::atomic::Ordering::Relaxed);
            progress.publish_for_test(&root, &feed, reported).await?;
            let durable = progress.load(&parent, &feed).await?;
            ensure!(durable==puller.pipeline.checkpoint && durable<ddl_ts,"durable root crossed unresolved DDL");
            let barrier:u64=sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?").bind(&feed).fetch_one(&mut down).await?;
            ensure!(barrier==checkpoint,"unapplied cached DDL moved the SQL barrier");
            let stamps=puller.pipeline.store.prefix_stamps(durable,complete,&jobs.prefix).await?;
            ensure!(stamps.contains(&ddl_ts),"cached DDL disappeared before catalog application");
            parent.check().await?;
            Ok::<_,anyhow::Error>(json!({"incomplete":incomplete,"durable_checkpoint":durable,"ddl_ts":ddl_ts,"complete_frontier":complete,"global_frontier":global,"ddl_retained":true,"fresh_parent_valid":true}))
        }.await;
                if let Some(pool) = control.sql_control.take() {
                    pool.close().await?;
                }
                crate::sql_session::release(&mut down, &feed).await?;
                drop(puller);
                drop(sender);
                std::fs::remove_dir_all(directory)?;
                results.push(outcome?);
            }
            down.close().await?;
            presence.close().await;
            println!(
                "CACHED_DDL_PUMP_RESULT {}",
                json!({"completed":true,"complete_prefix_returns_before_source_receive":true,"root_checkpoint_stops_before_ddl":true,"partial_source_frontier_blocks_publication":true,"cases":results})
            );
            Ok(())
        }
    }

    mod scoped_source_test {
        use super::*;

        #[tonic::async_trait]
        impl crate::keyspacepb::keyspace_server::Keyspace for Rpc {
            async fn load_keyspace(
                &self,
                request: tonic::Request<crate::keyspacepb::LoadKeyspaceRequest>,
            ) -> Result<tonic::Response<crate::keyspacepb::LoadKeyspaceResponse>, tonic::Status>
            {
                assert_eq!(
                    request
                        .metadata()
                        .get("pd-forwarded-host")
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    *self.pd.leader.lock().unwrap()
                );
                let request = request.into_inner();
                assert_eq!(request.header.unwrap().cluster_id, 42);
                let mut response = crate::keyspacepb::LoadKeyspaceResponse {
                    header: pd_header(),
                    ..Default::default()
                };
                if request.name == "missing" {
                    response.header.as_mut().unwrap().error = Some(pdpb::Error {
                        r#type: 9,
                        message: "ENTRY_NOT_FOUND".into(),
                    });
                } else {
                    if request.name == "wrong-cluster" {
                        response.header.as_mut().unwrap().cluster_id = 43;
                    }
                    response.keyspace = Some(crate::keyspacepb::KeyspaceMeta {
                        id: if request.name == "oversized" {
                            1 << 24
                        } else {
                            1
                        },
                        state: if request.name == "disabled" { 1 } else { 0 },
                        name: if request.name == "renamed" {
                            "other".into()
                        } else {
                            request.name
                        },
                        ..Default::default()
                    });
                }
                Ok(tonic::Response::new(response))
            }
        }

        #[tokio::test]
        async fn pd_keyspace_loading_binds_metadata_and_rejects_bad_responses() {
            let wire = wire().await;
            let endpoint = format!("http://{}", wire.address);
            let pd = Pd::connect_keyspace(&endpoint, Default::default(), Some("keyspace1"))
                .await
                .unwrap();
            assert_eq!(pd.codec().id(), Some(1));
            assert_eq!(pd.keyspace_meta().unwrap().name, "keyspace1");
            for (name, expected) in [
                ("wrong-cluster", "cluster mismatch"),
                ("oversized", "24 bits"),
                ("renamed", "different keyspace name"),
            ] {
                let error = Pd::connect_keyspace(&endpoint, Default::default(), Some(name))
                    .await
                    .err()
                    .unwrap();
                assert!(error.to_string().contains(expected), "{error:#}");
            }
            let error = Pd::connect_keyspace(&endpoint, Default::default(), Some("missing"))
                .await
                .err()
                .unwrap();
            assert_eq!(
                error
                    .downcast_ref::<super::super::keyspace::LoadError>()
                    .unwrap()
                    .code,
                9
            );
            assert_eq!(Pd::connect(&endpoint).await.unwrap().codec().id(), None);
        }

        #[tokio::test]
        async fn scoped_source_translates_requests_rows_and_retry_once() {
            let mut wire = wire().await;
            let endpoint = format!("http://{}", wire.address);
            let mut pd = Pd::connect_keyspace(&endpoint, Default::default(), Some("keyspace1"))
                .await
                .unwrap();
            let codec = pd.codec();
            let table = extension_table(1);
            let key = [table.prefix.clone(), vec![1]].concat();
            let (start, end) = table.spans().remove(0);
            let (wire_start, wire_end) = codec.encode_comparable_range(&start, &end).unwrap();
            *wire.pd.topology.lock().await = vec![discovered(7, &wire_start, &wire_end, &wire)];
            let root = std::env::temp_dir().join(format!("scoped-source-{}", uuid::Uuid::new_v4()));
            let (_stop, mut control) = crate::worker::Control::new(String::new());
            control.sorter_dir = root.clone();
            let mut puller =
                Puller::connect_local(&mut pd, &[&table], 10, true, "scoped", &control)
                    .await
                    .unwrap();
            let first = wire.request().await;
            assert_eq!((&first.start_key, &first.end_key), (&wire_start, &wire_end));
            assert_eq!(
                (
                    &puller.subscriptions[&7].request.start_key,
                    &puller.subscriptions[&7].request.end_key
                ),
                (&start, &end)
            );
            send(
                &wire,
                vec![
                    entries(
                        7,
                        first.request_id,
                        vec![
                            committed(&codec.encode_key(&key), 20, b"first"),
                            initialized(),
                        ],
                    ),
                    resolved(7, first.request_id, 25),
                ],
            )
            .await;
            frontier(&mut puller, &mut control, 25).await;
            assert_eq!(
                puller.pipeline.store.batch(20, &[], None).await.unwrap()[0].key,
                key
            );
            send(
                &wire,
                vec![region_error(
                    7,
                    first.request_id,
                    cdcpb::Error {
                        epoch_not_match: Some(vec![]),
                        ..Default::default()
                    },
                )],
            )
            .await;
            let second = registration(&mut wire, &mut puller, &mut control).await;
            assert_eq!(
                (&second.start_key, &second.end_key),
                (&wire_start, &wire_end)
            );
            assert!(second.request_id > first.request_id);
            assert_eq!(second.checkpoint_ts, 25);
            let foreign = crate::keyspace::Codec::txn(2)
                .unwrap()
                .encode_key(&key)
                .into_owned();
            send(
                &wire,
                vec![
                    entries(
                        7,
                        first.request_id,
                        vec![committed(&foreign, 30, b"obsolete")],
                    ),
                    entries(
                        7,
                        second.request_id,
                        vec![
                            committed(&codec.encode_key(&key), 30, b"second"),
                            initialized(),
                        ],
                    ),
                    resolved(7, second.request_id, 35),
                ],
            )
            .await;
            frontier(&mut puller, &mut control, 35).await;
            let mut rows = puller.pipeline.store.batch(20, &[], None).await.unwrap();
            rows.extend(puller.pipeline.store.batch(30, &[], None).await.unwrap());
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().all(|row| row.key == key));
            drop(puller);
            std::fs::remove_dir_all(root).unwrap();
        }

        #[tokio::test]
        #[ignore = "requires the genuine owned NextGen PD/CSE/TiDB stack"]
        async fn native_scoped_cdc_insert_update_delete_reconnect() {
            use sqlx::{Connection, Executor};
            let result=tokio::time::timeout(Duration::from_secs(90),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();let sql_uri=std::env::var("TICDC_TEST_NEXTGEN_SQL").unwrap();
        let mut sql=sqlx::MySqlConnection::connect(&sql_uri).await.unwrap();
        sql.execute("CREATE DATABASE x202_source_probe").await.unwrap();
        sql.execute("CREATE TABLE x202_source_probe.t (id INT PRIMARY KEY, v INT)").await.unwrap();
        let mut pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let system=Pd::connect_keyspace(&endpoint,Default::default(),Some("SYSTEM")).await.unwrap();assert_ne!(pd.codec().id(),system.codec().id());
        let now=pd.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let mut snapshot=crate::metadata::Snapshot::open(pd.clone(),checkpoint).await.unwrap();
        let dbs=snapshot.hash(b"DBs").await.unwrap();assert!(dbs.iter().any(|(_,v)|serde_json::from_slice::<serde_json::Value>(v).unwrap()["db_name"]["L"]=="x202_source_probe"));
        let mut sys_snapshot=crate::metadata::Snapshot::open(system.clone(),checkpoint).await.unwrap();let sys_dbs=sys_snapshot.hash(b"DBs").await.unwrap();assert!(!sys_dbs.is_empty());assert!(sys_dbs.iter().all(|(_,v)|serde_json::from_slice::<serde_json::Value>(v).unwrap()["db_name"]["L"]!="x202_source_probe"));
        let table=Table::load(&reqwest::Client::new(),"http://127.0.0.1:10080/schema/x202_source_probe/t","x202_source_probe","t").await.unwrap();
        let root=std::env::temp_dir().join(format!("native-scoped-source-{}",uuid::Uuid::new_v4()));
        let(_stop,mut control)=crate::worker::Control::new(sql_uri);control.sorter_dir=root.clone();
        let mut puller=Puller::connect(&mut pd,&[&table],checkpoint,true,"native-scoped",&mut control).await.unwrap();
        sql.execute("INSERT INTO x202_source_probe.t VALUES (1,10)").await.unwrap();
        let now=pd.tso().await.unwrap();let first=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<first {puller.next(&mut control).await.unwrap();}
        assert_eq!(read_through(&mut puller,first).await.len(),1);
        let(address,generation)=puller.stores.iter().map(|(a,s)|(a.clone(),s.generation)).next().unwrap();
        puller.fail_store(StoreFailure{address,generation,error:anyhow::anyhow!("explicit local reconnect probe")}).await.unwrap();
        sql.execute("UPDATE x202_source_probe.t SET v=11 WHERE id=1").await.unwrap();
        sql.execute("DELETE FROM x202_source_probe.t WHERE id=1").await.unwrap();
        let now=pd.tso().await.unwrap();let final_tso=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<final_tso {puller.next(&mut control).await.unwrap();}
        let rows=read_through(&mut puller,final_tso).await;assert_eq!(rows.len(),3);
        assert_eq!(rows.iter().map(|r|r.op_type).collect::<Vec<_>>(),vec![1,1,2]);
        assert_eq!(table.stored_values(&rows[0].key,&rows[0].value).unwrap(),vec!["1","10"]);
        assert_eq!(table.stored_values(&rows[1].key,&rows[1].value).unwrap(),vec!["1","11"]);
        assert_eq!(table.stored_values(&rows[1].key,&rows[1].old_value).unwrap(),vec!["1","10"]);
        assert_eq!(table.stored_values(&rows[2].key,&rows[2].old_value).unwrap(),vec!["1","11"]);
        assert!(rows.iter().all(|row|table.matches_key(&row.key)&&row.commit_ts>checkpoint));
        println!("NEXTGEN_SCOPED_CDC_RECONNECT user_id={:?} system_id={:?} checkpoint={} final={} table_id={} rows={} old_values_verified=true",pd.codec().id(),system.codec().id(),checkpoint,final_tso,table.id,rows.len());
        drop(puller);std::fs::remove_dir_all(root).unwrap();
    }).await;
            result.unwrap();
        }

        async fn read_through(puller: &mut Puller, upper: u64) -> Vec<Row> {
            let mut result = Vec::new();
            let mut stamp = puller.pipeline.store.first(upper).await.unwrap();
            while let Some(ts) = stamp {
                result.extend(puller.pipeline.store.batch(ts, &[], None).await.unwrap());
                stamp = puller.pipeline.store.next_stamp(ts, upper).await.unwrap();
            }
            result
        }

        #[tokio::test]
        async fn keyspace_identity_binds_pd_and_rejects_stale_or_disabled_scopes() {
            let wire = wire().await;
            let pd = Pd::connect(&format!("http://{}", wire.address))
                .await
                .unwrap();
            let identity = super::super::keyspace::Identity {
                name: "keyspace1".into(),
                id: 1,
            };
            let scoped = pd.source_for_keyspace(Some(&identity)).await.unwrap();
            assert_eq!(scoped.keyspace_identity(), Some(identity.clone()));
            assert!(pd.keyspace_meta().is_none());
            let mut stale = identity.clone();
            stale.id = 2;
            assert!(pd
                .source_for_keyspace(Some(&stale))
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("keyspace identity"));
            let disabled = super::super::keyspace::Identity {
                name: "disabled".into(),
                id: 1,
            };
            assert!(pd
                .source_for_keyspace(Some(&disabled))
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("not enabled"));
            assert!(scoped.source_for_keyspace(None).await.is_err());
            assert!(pd
                .source_for_keyspace(None)
                .await
                .unwrap()
                .keyspace_meta()
                .is_none());
        }

        #[tokio::test]
        async fn gc_retirement_binds_disabled_scope_and_rejects_unconfirmed_scope() {
            let wire = wire().await;
            let pd = Pd::connect(&format!("http://{}", wire.address))
                .await
                .unwrap();
            let identity = |name: &str, id| super::super::keyspace::Identity {
                name: name.into(),
                id,
            };
            let disabled = identity("disabled", 1);
            let bound = pd
                .source_for_gc_retirement(Some(&disabled))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(bound.keyspace_identity(), Some(disabled.clone()));
            assert!(pd.source_for_keyspace(Some(&disabled)).await.is_err());
            assert!(pd.keyspace_meta().is_none());
            for retired in [identity("missing", 1), identity("keyspace1", 2)] {
                assert!(pd
                    .source_for_gc_retirement(Some(&retired))
                    .await
                    .unwrap()
                    .is_none());
            }
            for unknown in [identity("wrong-cluster", 1), identity("oversized", 1)] {
                assert!(pd.source_for_gc_retirement(Some(&unknown)).await.is_err());
            }
            assert!(bound.source_for_gc_retirement(None).await.is_err());
        }
    }

    mod whole_layout_growth_test {
        use super::*;

        #[tokio::test]
        async fn initial_whole_layout_keeps_identity_for_later_region_growth() {
            let wire = wire().await;
            let table = extension_table(42);
            let (start, end) = table.spans().remove(0);
            *wire.pd.topology.lock().await = vec![discovered(1, &start, &end, &wire)];
            let mut pd = Pd::connect(&format!("http://{}", wire.address))
                .await
                .unwrap();
            let split = regions::Split {
                threshold: 2,
                per_span: 2,
                write_threshold: 0,
                check_splittable: false,
                tuning: Default::default(),
            };
            let mut plan = layout::Plan::default();
            let captures = vec![("capture-a".into(), "a:8300".into())];
            assert!(plan
                .initialize_regions(&mut pd, &[&table], &captures, &split)
                .await
                .unwrap());
            let whole = plan
                .layout(&table)
                .expect("whole table must be observable before it grows")
                .clone();
            whole.validate(&table).unwrap();
            assert_eq!(whole.spans.len(), 1);
            assert_eq!(whole.spans[0].span.start, start);
            assert_eq!(whole.spans[0].span.end, end);
            assert_eq!(whole.spans[0].capture, "capture-a");
            let reordered = vec![("capture-b".into(), "b:8300".into()), captures[0].clone()];
            assert!(!plan
                .initialize_regions(&mut pd, &[&table], &reordered, &split)
                .await
                .unwrap());
            let retained = plan.layout(&table).unwrap();
            assert_eq!(retained.spans[0].id, whole.spans[0].id);
            assert_eq!(retained.spans[0].capture, whole.spans[0].capture);
        }
    }

    #[test]
    fn recovery_range_start_preserves_shared_spans_and_retry_frontiers() {
        let starts = vec![
            (b"a".to_vec(), b"c".to_vec(), 150),
            (b"e".to_vec(), b"g".to_vec(), 99),
            (b"x".to_vec(), b"z".to_vec(), 40),
        ];
        assert_eq!(range_start(&starts, b"a", b"c", 40), 150);
        assert_eq!(range_start(&starts, b"a", b"g", 40), 99);
        assert_eq!(range_start(&starts, b"a", b"g", 120), 120);
        assert_eq!(range_start(&starts, b"c", b"e", 40), 40);
        assert_eq!(range_start(&starts, b"a", b"z", 40), 40);
    }
}

#[cfg(test)]
pub(crate) mod scoped_gc_test {
    use super::*;
    use std::sync::{
        atomic::{AtomicU64, AtomicU8, Ordering},
        Mutex,
    };
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
    use tonic::{Request, Response, Status};

    type Points = BTreeMap<(Option<u32>, String), (i64, u64)>;
    type Calls = Vec<(String, Option<u32>, i64, u64)>;
    struct State {
        cluster: u64,
        address: String,
        points: Mutex<Points>,
        calls: Mutex<Calls>,
        bad: AtomicU8,
        floor_offset: AtomicU64,
        config: Mutex<std::collections::HashMap<String, String>>,
        etcd: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
        etcd_calls: Mutex<Vec<Vec<u8>>>,
        metadata_key_override: Mutex<Option<Vec<u8>>>,
    }
    impl State {
        fn header(&self) -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: self.cluster,
                error: None,
            })
        }
        fn verify<T>(&self, request: &Request<T>) {
            assert_eq!(
                request
                    .metadata()
                    .get("pd-forwarded-host")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                format!("http://{}", self.address)
            );
        }
        fn id(scope: Option<pdpb::KeyspaceScope>) -> u32 {
            match scope.unwrap().keyspace.unwrap() {
                pdpb::keyspace_scope::Keyspace::KeyspaceId(id) => id,
            }
        }
        fn floor(id: u32) -> u64 {
            match id {
                0 => 60,
                1 => 80,
                _ => 70,
            }
        }
        fn state(
            &self,
            request: Request<pdpb::GetGcStateRequest>,
        ) -> Result<Response<pdpb::GetGcStateResponse>, Box<Status>> {
            self.verify(&request);
            let r = request.into_inner();
            assert_eq!(r.header.unwrap().cluster_id, self.cluster);
            let id = Self::id(r.keyspace_scope);
            let id = if self.bad.load(Ordering::SeqCst) == 4 {
                u32::MAX
            } else {
                id
            };
            self.calls
                .lock()
                .unwrap()
                .push(("state".into(), Some(id), 0, 0));
            let bad = self.bad.load(Ordering::SeqCst);
            match bad {
                5 => return Err(Box::new(Status::unimplemented("owned old PD fixture"))),
                6 => return Err(Box::new(Status::unavailable("owned temporary outage"))),
                7 => {
                    return Err(Box::new(Status::permission_denied(
                        "owned permission failure",
                    )))
                }
                _ => {}
            }
            let mut header = self.header();
            if bad == 3 {
                header.as_mut().unwrap().cluster_id += 1;
            }
            Ok(Response::new(pdpb::GetGcStateResponse {
                header,
                gc_state: (bad != 2).then(|| pdpb::GcState {
                    keyspace_scope: gc::scope(if bad == 1 { id ^ 1 } else { id }),
                    is_keyspace_level_gc: bad != 4,
                    txn_safe_point: Self::floor(id) + self.floor_offset.load(Ordering::SeqCst),
                    gc_safe_point: 0,
                    gc_barriers: if r.exclude_gc_barriers {
                        vec![]
                    } else {
                        self.points
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|((scope, _), _)| *scope == Some(id))
                            .map(|((_, service), (ttl, point))| pdpb::GcBarrierInfo {
                                barrier_id: service.clone(),
                                barrier_ts: *point,
                                ttl_seconds: *ttl,
                            })
                            .collect()
                    },
                }),
            }))
        }
        fn set(
            &self,
            request: Request<pdpb::SetGcBarrierRequest>,
        ) -> Result<Response<pdpb::SetGcBarrierResponse>, Box<Status>> {
            self.verify(&request);
            let r = request.into_inner();
            assert_eq!(r.header.unwrap().cluster_id, self.cluster);
            let id = Self::id(r.keyspace_scope);
            let id = if self.bad.load(Ordering::SeqCst) == 4 {
                u32::MAX
            } else {
                id
            };
            self.calls
                .lock()
                .unwrap()
                .push(("set".into(), Some(id), r.ttl_seconds, r.barrier_ts));
            if r.barrier_ts < Self::floor(id) {
                return Err(Box::new(Status::failed_precondition(
                    "barrier behind txn safepoint",
                )));
            }
            self.points.lock().unwrap().insert(
                (Some(id), r.barrier_id.clone()),
                (r.ttl_seconds, r.barrier_ts),
            );
            Ok(Response::new(pdpb::SetGcBarrierResponse {
                header: self.header(),
                new_barrier_info: Some(pdpb::GcBarrierInfo {
                    barrier_id: r.barrier_id,
                    barrier_ts: r.barrier_ts,
                    ttl_seconds: r.ttl_seconds,
                }),
            }))
        }
        fn delete(
            &self,
            request: Request<pdpb::DeleteGcBarrierRequest>,
        ) -> Result<Response<pdpb::DeleteGcBarrierResponse>, Box<Status>> {
            self.verify(&request);
            let r = request.into_inner();
            assert_eq!(r.header.unwrap().cluster_id, self.cluster);
            let id = Self::id(r.keyspace_scope);
            let id = if self.bad.load(Ordering::SeqCst) == 4 {
                u32::MAX
            } else {
                id
            };
            self.calls
                .lock()
                .unwrap()
                .push(("delete".into(), Some(id), 0, 0));
            let deleted = self
                .points
                .lock()
                .unwrap()
                .remove(&(Some(id), r.barrier_id.clone()));
            Ok(Response::new(pdpb::DeleteGcBarrierResponse {
                header: self.header(),
                deleted_barrier_info: deleted.map(|(ttl, point)| pdpb::GcBarrierInfo {
                    barrier_id: r.barrier_id,
                    barrier_ts: point,
                    ttl_seconds: ttl,
                }),
            }))
        }
        fn legacy(
            &self,
            request: Request<pdpb::UpdateServiceSafePointV2Request>,
        ) -> Result<Response<pdpb::UpdateServiceSafePointV2Response>, Box<Status>> {
            self.verify(&request);
            let r = request.into_inner();
            assert_eq!(r.header.unwrap().cluster_id, self.cluster);
            let pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id) =
                r.keyspace.unwrap();
            let id = if self.bad.load(Ordering::SeqCst) == 4 {
                u32::MAX
            } else {
                id
            };
            let service = String::from_utf8(r.service_id.clone()).unwrap();
            self.calls
                .lock()
                .unwrap()
                .push(("legacy".into(), Some(id), r.ttl, r.safe_point));
            if r.ttl <= 0 {
                self.points.lock().unwrap().remove(&(Some(id), service));
            } else if r.safe_point >= Self::floor(id) {
                self.points
                    .lock()
                    .unwrap()
                    .insert((Some(id), service), (r.ttl, r.safe_point));
            }
            Ok(Response::new(pdpb::UpdateServiceSafePointV2Response {
                header: self.header(),
                service_id: r.service_id,
                ttl: r.ttl,
                min_safe_point: Self::floor(id),
            }))
        }
    }
    #[derive(Clone)]
    struct Rpc(Arc<State>);
    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for Rpc {
        type TsoStream = ReceiverStream<Result<pdpb::TsoResponse, Status>>;
        async fn tso(
            &self,
            _: Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> Result<Response<Self::TsoStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_members(
            &self,
            _: Request<pdpb::GetMembersRequest>,
        ) -> Result<Response<pdpb::GetMembersResponse>, Status> {
            Ok(Response::new(pdpb::GetMembersResponse {
                members: vec![pdpb::Member {
                    client_urls: vec![format!("http://{}", self.0.address)],
                }],
                header: self.0.header(),
                leader: Some(pdpb::Member {
                    client_urls: vec![format!("http://{}", self.0.address)],
                }),
            }))
        }
        async fn get_region(
            &self,
            _: Request<pdpb::GetRegionRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_region_by_id(
            &self,
            _: Request<pdpb::GetRegionByIdRequest>,
        ) -> Result<Response<pdpb::GetRegionResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_all_stores(
            &self,
            _: tonic::Request<crate::pdpb::GetAllStoresRequest>,
        ) -> std::result::Result<tonic::Response<crate::pdpb::GetAllStoresResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused fixture request"))
        }
        async fn get_store(
            &self,
            _: Request<pdpb::GetStoreRequest>,
        ) -> Result<Response<pdpb::GetStoreResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_gc_safe_point(
            &self,
            _: Request<pdpb::GetGcSafePointRequest>,
        ) -> Result<Response<pdpb::GetGcSafePointResponse>, Status> {
            self.0
                .calls
                .lock()
                .unwrap()
                .push(("classic-read".into(), None, 0, 0));
            Ok(Response::new(pdpb::GetGcSafePointResponse {
                header: self.0.header(),
                safe_point: 0,
            }))
        }
        async fn update_service_gc_safe_point(
            &self,
            request: Request<pdpb::UpdateServiceGcSafePointRequest>,
        ) -> Result<Response<pdpb::UpdateServiceGcSafePointResponse>, Status> {
            let r = request.into_inner();
            let service = String::from_utf8(r.service_id.clone()).unwrap();
            self.0
                .calls
                .lock()
                .unwrap()
                .push(("classic-write".into(), None, r.ttl, r.safe_point));
            if r.ttl == 0 {
                self.0.points.lock().unwrap().remove(&(None, service));
            } else {
                self.0
                    .points
                    .lock()
                    .unwrap()
                    .insert((None, service), (r.ttl, r.safe_point));
            }
            Ok(Response::new(pdpb::UpdateServiceGcSafePointResponse {
                header: self.0.header(),
                service_id: r.service_id,
                ttl: r.ttl,
                min_safe_point: 0,
            }))
        }
    }
    #[tonic::async_trait]
    impl crate::keyspacepb::keyspace_server::Keyspace for Rpc {
        async fn load_keyspace(
            &self,
            r: Request<crate::keyspacepb::LoadKeyspaceRequest>,
        ) -> Result<Response<crate::keyspacepb::LoadKeyspaceResponse>, Status> {
            let name = r.into_inner().name;
            let id = match name.as_str() {
                "zero" => 0,
                "keyspace1" => 1,
                "SYSTEM" => 0xfffffe,
                "unavailable" => {
                    return Err(Status::unavailable("owned keyspace transport outage"))
                }
                _ => {
                    return Ok(Response::new(crate::keyspacepb::LoadKeyspaceResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: self.0.cluster,
                            error: Some(pdpb::Error {
                                r#type: 9,
                                message: "keyspace not found".into(),
                            }),
                        }),
                        keyspace: None,
                    }))
                }
            };
            Ok(Response::new(crate::keyspacepb::LoadKeyspaceResponse {
                header: self.0.header(),
                keyspace: Some(crate::keyspacepb::KeyspaceMeta {
                    id,
                    name,
                    config: self.0.config.lock().unwrap().clone(),
                    ..Default::default()
                }),
            }))
        }
    }
    macro_rules! handler {
        ($name:ident,$request:ident,$response:ident,$method:ident) => {
            struct $name(Arc<State>);
            impl tonic::server::UnaryService<pdpb::$request> for $name {
                type Response = pdpb::$response;
                type Future = BoxFuture<Response<Self::Response>, Status>;
                fn call(&mut self, r: Request<pdpb::$request>) -> Self::Future {
                    let state = self.0.clone();
                    Box::pin(async move { state.$method(r).map_err(|error| *error) })
                }
            }
        };
    }
    handler!(Read, GetGcStateRequest, GetGcStateResponse, state);
    handler!(Set, SetGcBarrierRequest, SetGcBarrierResponse, set);
    handler!(
        Delete,
        DeleteGcBarrierRequest,
        DeleteGcBarrierResponse,
        delete
    );
    handler!(
        Legacy,
        UpdateServiceSafePointV2Request,
        UpdateServiceSafePointV2Response,
        legacy
    );
    #[derive(Clone)]
    struct Routed {
        old: pdpb::pd_server::PdServer<Rpc>,
        state: Arc<State>,
    }
    impl tonic::server::NamedService for Routed {
        const NAME: &'static str = "pdpb.PD";
    }
    impl<B> Service<http::Request<B>> for Routed
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            macro_rules! invoke {
                ($handler:ident) => {{
                    let state = self.state.clone();
                    Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary($handler(state), request).await)
                    })
                }};
            }
            match request.uri().path() {
                "/pdpb.PD/GetGCState" => invoke!(Read),
                "/pdpb.PD/SetGCBarrier" => invoke!(Set),
                "/pdpb.PD/DeleteGCBarrier" => invoke!(Delete),
                "/pdpb.PD/UpdateServiceSafePointV2" => invoke!(Legacy),
                _ => self.old.call(request),
            }
        }
    }
    pub(crate) struct Fixture {
        state: Arc<State>,
        server: tokio::task::JoinHandle<()>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }
    impl Fixture {
        pub(crate) fn put_metadata(&self, key: &[u8], value: &[u8]) {
            self.state
                .etcd
                .lock()
                .unwrap()
                .insert(key.to_vec(), value.to_vec());
        }
        pub(crate) fn metadata_requests(&self) -> Vec<Vec<u8>> {
            self.state.etcd_calls.lock().unwrap().clone()
        }
        pub(crate) fn override_metadata_key(&self, key: Option<Vec<u8>>) {
            *self.state.metadata_key_override.lock().unwrap() = key;
        }

        pub(crate) fn url(&self) -> String {
            format!("http://{}", self.state.address)
        }
        pub(crate) fn protected_points(&self) -> Vec<(Option<u32>, String, u64)> {
            self.state
                .points
                .lock()
                .unwrap()
                .iter()
                .map(|((scope, service), (_, point))| (*scope, service.clone(), *point))
                .collect()
        }

        pub(crate) async fn new() -> Self {
            static CLUSTER: AtomicU64 = AtomicU64::new(0x20500000);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let state = Arc::new(State {
                cluster: CLUSTER.fetch_add(1, Ordering::SeqCst),
                address: listener.local_addr().unwrap().to_string(),
                points: Mutex::default(),
                calls: Mutex::default(),
                bad: AtomicU8::new(0),
                floor_offset: AtomicU64::new(0),
                config: Mutex::default(),
                etcd: Mutex::default(),
                etcd_calls: Mutex::default(),
                metadata_key_override: Mutex::default(),
            });
            let rpc = Rpc(state.clone());
            let routed = Routed {
                old: pdpb::pd_server::PdServer::new(rpc.clone()),
                state: state.clone(),
            };
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(routed)
                    .add_service(crate::etcdserverpb::kv_server::KvServer::new(rpc.clone()))
                    .add_service(crate::keyspacepb::keyspace_server::KeyspaceServer::new(rpc))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap()
            });
            Self { state, server }
        }
        async fn pd(&self, name: &str, legacy: bool) -> Pd {
            Pd::connect_scoped(
                &format!("http://{}", self.state.address),
                Default::default(),
                Some(name),
                legacy,
            )
            .await
            .unwrap()
        }
    }

    #[tokio::test]
    async fn scoped_gc_protect_and_release_never_touch_the_classic_scope() {
        let fixture = Fixture::new().await;
        for legacy in [false, true] {
            for (name, id) in [("zero", 0), ("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
                let mut pd = fixture.pd(name, legacy).await;
                pd.protect("same", 100).await.unwrap();
                assert_eq!(
                    fixture
                        .state
                        .points
                        .lock()
                        .unwrap()
                        .get(&(Some(id), format!("ticdc-rs:keyspace:{id}:same")))
                        .copied(),
                    Some((3600, 99))
                );
                assert_eq!(pd.safe_point().await.unwrap(), State::floor(id));
                pd.release("same").await.unwrap();
                assert!(!fixture
                    .state
                    .points
                    .lock()
                    .unwrap()
                    .contains_key(&(Some(id), format!("ticdc-rs:keyspace:{id}:same"))));
            }
        }
        let calls = fixture.state.calls.lock().unwrap();
        assert!(calls.iter().all(|(_, id, _, _)| id.is_some()));
        assert!(calls
            .iter()
            .any(|(method, _, ttl, _)| method == "legacy" && *ttl == -1));
        assert!(calls
            .iter()
            .filter(|(method, _, ttl, _)| method == "legacy" && *ttl == 1)
            .all(|(_, _, _, point)| *point == 0));
    }

    #[tokio::test]
    async fn scoped_gc_txn_floor_rejects_admission_and_runtime_even_before_physical_gc() {
        let fixture = Fixture::new().await;
        for legacy in [false, true] {
            for runtime in [false, true] {
                let pd = fixture.pd("keyspace1", legacy).await;
                let mut pd = if runtime { pd.for_runtime() } else { pd };
                let error = pd.protect("expired", 80).await.expect_err(
                    "txn floor must reject the stale checkpoint while physical GC is zero",
                );
                if runtime {
                    assert!(error.is::<crate::catalog::SnapshotLostByGc>(), "{error:#}");
                } else {
                    assert!(error.is::<BeforeGc>(), "{error:#}");
                }
            }
        }
    }

    #[tokio::test]
    async fn scoped_gc_missing_foreign_and_wrong_cluster_states_fail_closed() {
        let fixture = Fixture::new().await;
        for bad in [1, 2, 3] {
            fixture.state.bad.store(bad, Ordering::SeqCst);
            let mut pd = fixture.pd("keyspace1", false).await;
            let error = pd
                .safe_point()
                .await
                .expect_err("invalid GC state must never become a zero floor");
            assert!(
                error.to_string().contains(match bad {
                    1 => "another keyspace",
                    2 => "missing PD GC state",
                    _ => "cluster mismatch",
                }),
                "{error:#}"
            );
            assert!(fixture.state.points.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn scoped_gc_shared_pd_scope_keeps_lease_identities_separate() {
        // A PD reply can explicitly normalize a non-independent keyspace to the
        // shared NullKeyspace. Lease IDs must remain scoped even in that case.
        let fixture = Fixture::new().await;
        fixture.state.bad.store(4, Ordering::SeqCst);
        let mut a = fixture.pd("keyspace1", false).await;
        let mut b = fixture.pd("SYSTEM", false).await;
        a.protect("same", 100).await.unwrap();
        b.protect("same", 100).await.unwrap();
        {
            let points = fixture.state.points.lock().unwrap();
            assert_eq!(points.len(), 2);
            assert!(points.keys().all(|(scope, _)| *scope == Some(u32::MAX)));
        }
        a.release("same").await.unwrap();
        assert_eq!(fixture.state.points.lock().unwrap().len(), 1);
        assert!(fixture
            .state
            .points
            .lock()
            .unwrap()
            .contains_key(&(Some(u32::MAX), "ticdc-rs:keyspace:16777214:same".into())));
        b.release("same").await.unwrap();
        assert!(fixture.state.points.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn scoped_gc_checkpoint_one_after_txn_floor_is_valid() {
        let fixture = Fixture::new().await;
        for legacy in [false, true] {
            let mut pd = fixture.pd("keyspace1", legacy).await;
            pd.protect("edge", State::floor(1) + 1).await.unwrap();
            assert_eq!(
                fixture
                    .state
                    .points
                    .lock()
                    .unwrap()
                    .get(&(Some(1), "ticdc-rs:keyspace:1:edge".into()))
                    .map(|(_, point)| *point),
                Some(State::floor(1))
            );
            pd.release("edge").await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires the genuine owned NextGen PD/CSE/TiDB stack"]
    async fn native_scoped_gc_barriers_legacy_and_aggregate_ownership() {
        let result=tokio::time::timeout(Duration::from_secs(60),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let mut user=Pd::connect_scoped(&endpoint,Default::default(),Some("keyspace1"),false).await.unwrap();
        let mut system=Pd::connect_scoped(&endpoint,Default::default(),Some("SYSTEM"),false).await.unwrap();
        let now=user.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let tag=format!("native-gc-x205-{}",uuid::Uuid::new_v4());
        let mut cases=0;
        for legacy in [false,true] {
            user.gc_legacy=legacy;system.gc_legacy=legacy;
            user.protect(&tag,checkpoint).await.unwrap();system.protect(&tag,checkpoint).await.unwrap();
            let user_id=user.codec().id().unwrap();let system_id=system.codec().id().unwrap();
            let user_service=format!("ticdc-rs:keyspace:{user_id}:{tag}");let system_service=format!("ticdc-rs:keyspace:{system_id}:{tag}");
            let us=user.gc_client.state(user.cluster_id,user_id,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,system_id,true).await.unwrap();
            assert!(us.txn_safe_point>us.gc_safe_point&&ss.txn_safe_point>ss.gc_safe_point);
            assert_eq!(user.safe_point().await.unwrap(),us.txn_safe_point);assert_eq!(system.safe_point().await.unwrap(),ss.txn_safe_point);
            assert!(us.gc_barriers.iter().any(|b|b.barrier_id==user_service&&b.barrier_ts==checkpoint-1));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service&&b.barrier_ts==checkpoint-1));
            user.release(&tag).await.unwrap();let ss=system.gc_client.state(system.cluster_id,system_id,true).await.unwrap();assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));
            let us=user.gc_client.state(user.cluster_id,user_id,true).await.unwrap();assert!(!us.gc_barriers.iter().any(|b|b.barrier_id==user_service));
            system.release(&tag).await.unwrap();
            for runtime in [false,true] {
                let mut old=if runtime{user.clone().for_runtime()}else{user.clone()};
                let error=old.protect(&format!("{tag}-old"),us.txn_safe_point).await.expect_err("transaction floor protects snapshots before physical GC");
                if runtime{assert!(error.is::<crate::catalog::SnapshotLostByGc>(),"{error:#}");}else{assert!(error.is::<BeforeGc>(),"{error:#}");}
                old.release(&format!("{tag}-old")).await.unwrap();
            }
            cases+=1;
        }
        user.gc_legacy=false;system.gc_legacy=false;
        let (failed,_)=tokio::sync::watch::channel(false);let mut presence=crate::presence::Presence::register(&endpoint,&tag,"127.0.0.1:1",failed).await.unwrap();assert!(presence.try_lead().await.unwrap());let owner=presence.authority().unwrap();
        let mut manifest=owner.checkpoint_store("native-gc-owner");manifest.commit(b"verified committed revision".to_vec()).await.unwrap();let revision=manifest.revision();assert!(revision>0);
        let mut user=user.with_gc_scope(Some(&owner),Some(revision)).unwrap();let mut system=system.with_gc_scope(Some(&owner),Some(revision)).unwrap();
        let mut ua=gc_compat::Aggregate::new(&user).unwrap();let mut sa=gc_compat::Aggregate::new(&system).unwrap();
        ua.publish(&mut user,checkpoint,1).await.unwrap();sa.publish(&mut system,checkpoint,1).await.unwrap();
        let base=gc_compat::service(&owner.cdc_cluster,owner.etcd_cluster);let uid=user.codec().id().unwrap();let sid=system.codec().id().unwrap();
        let user_service=format!("{base}:keyspace:{uid}");let system_service=format!("{base}:keyspace:{sid}");
        let us=user.gc_client.state(user.cluster_id,uid,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();
        assert!(us.gc_barriers.iter().any(|b|b.barrier_id==user_service));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));
        ua.clear(&mut user).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==system_service));sa.clear(&mut system).await.unwrap();
        // Re-create an old fenced feed lease in both namespaces. A new user
        // lease may retire only the user's old revision, retaining SYSTEM.
        let mut old_user=user.clone().with_gc_scope(Some(&owner),Some(revision)).unwrap();let mut old_system=system.clone().with_gc_scope(Some(&owner),Some(revision)).unwrap();
        let mut manifest=owner.checkpoint_store("native-gc-owner");manifest.load().await.unwrap();manifest.commit(b"second committed revision".to_vec()).await.unwrap();let next=manifest.revision();assert!(next>revision);
        old_user.protect(&tag,checkpoint).await.unwrap();old_system.protect(&tag,checkpoint).await.unwrap();
        let mut current=user.clone().with_gc_scope(Some(&owner),Some(next)).unwrap();current.protect(&tag,checkpoint).await.unwrap();
        let old_user_id=old_user.gc_scope.as_ref().unwrap().fence.service(&format!("keyspace:{uid}:{tag}"));let old_system_id=old_system.gc_scope.as_ref().unwrap().fence.service(&format!("keyspace:{sid}:{tag}"));
        let us=user.gc_client.state(user.cluster_id,uid,true).await.unwrap();let ss=system.gc_client.state(system.cluster_id,sid,true).await.unwrap();assert!(!us.gc_barriers.iter().any(|b|b.barrier_id==old_user_id));assert!(ss.gc_barriers.iter().any(|b|b.barrier_id==old_system_id));
        current.release(&tag).await.unwrap();old_system.release(&tag).await.unwrap();presence.close().await;
        println!("NEXTGEN_SCOPED_GC user_id={uid} system_id={sid} checkpoint={checkpoint} modes={cases} txn_floor_checked=true aggregate_scope_checked=true old_fence_cleanup_isolated=true");
    }).await;
        result.unwrap();
    }

    #[tonic::async_trait]
    impl crate::etcdserverpb::kv_server::Kv for Rpc {
        async fn txn(
            &self,
            _: Request<crate::etcdserverpb::TxnRequest>,
        ) -> Result<Response<crate::etcdserverpb::TxnResponse>, Status> {
            Err(Status::unimplemented("read-only visibility fixture"))
        }
        async fn range(
            &self,
            r: Request<crate::etcdserverpb::RangeRequest>,
        ) -> Result<Response<crate::etcdserverpb::RangeResponse>, Status> {
            let key = r.into_inner().key;
            self.0.etcd_calls.lock().unwrap().push(key.clone());
            let value = self.0.etcd.lock().unwrap().get(&key).cloned();
            Ok(Response::new(crate::etcdserverpb::RangeResponse {
                header: None,
                kvs: value
                    .into_iter()
                    .map(|value| crate::mvccpb::KeyValue {
                        key: self
                            .0
                            .metadata_key_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| key.clone()),
                        value,
                        lease: 123,
                        ..Default::default()
                    })
                    .collect(),
            }))
        }
    }

    #[tokio::test]
    async fn scoped_visibility_initializes_and_shares_only_the_same_binding() {
        let fixture = Fixture::new().await;
        let user = fixture.pd("keyspace1", false).await;
        let same = fixture.pd("keyspace1", false).await;
        let system = fixture.pd("SYSTEM", false).await;
        let zero = fixture.pd("zero", false).await;
        let classic = Pd::connect(&format!("http://{}", fixture.state.address))
            .await
            .unwrap();
        assert!(fixture.state.calls.lock().unwrap().is_empty());
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let pd = user.clone();
            tasks.spawn(async move { pd.open_metadata_visibility().await.unwrap() });
        }
        let cache = tasks.join_next().await.unwrap().unwrap();
        while let Some(other) = tasks.join_next().await {
            assert!(Arc::ptr_eq(&cache, &other.unwrap()));
        }
        assert!(matches!(
            cache.check(79),
            Err(crate::metadata_visibility::VisibilityError::TooEarly { point: 80, .. })
        ));
        assert!(cache.check(80).is_ok());
        assert!(Arc::ptr_eq(
            &cache,
            &same.open_metadata_visibility().await.unwrap()
        ));
        let system_cache = system.open_metadata_visibility().await.unwrap();
        let zero_cache = zero.open_metadata_visibility().await.unwrap();
        let classic_cache = classic.open_metadata_visibility().await.unwrap();
        assert!(!Arc::ptr_eq(&cache, &system_cache));
        assert!(!Arc::ptr_eq(&zero_cache, &classic_cache));
        assert!(system_cache.check(70).is_ok() && system_cache.check(69).is_err());
        assert!(zero_cache.check(60).is_ok() && zero_cache.check(59).is_err());
        assert!(classic_cache.check(0).is_ok());
        crate::metadata::Snapshot::open(user.clone(), 79)
            .await
            .unwrap();
        assert_eq!(
            fixture
                .state
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c.0 == "state")
                .count(),
            3
        );
        let mut rebound = user.clone();
        rebound.load_keyspace("SYSTEM").await.unwrap();
        assert!(Arc::ptr_eq(
            &system_cache,
            &rebound.open_metadata_visibility().await.unwrap()
        ));
        assert!(Arc::ptr_eq(
            &cache,
            &user.open_metadata_visibility().await.unwrap()
        ));
        assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn scoped_visibility_initial_errors_fail_closed_without_etcd_fallback() {
        for bad in [1, 2, 3, 6, 7] {
            let fixture = Fixture::new().await;
            let pd = fixture.pd("keyspace1", false).await;
            fixture.state.bad.store(bad, Ordering::SeqCst);
            assert!(
                crate::metadata::Snapshot::open(pd.clone(), 100)
                    .await
                    .is_err(),
                "bad state {bad} must prevent opening storage"
            );
            assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
            fixture.state.bad.store(0, Ordering::SeqCst);
            let cache = pd.open_metadata_visibility().await.unwrap();
            assert!(cache.check(79).is_err());
            assert!(cache.check(80).is_ok());
        }
    }

    fn visibility_path(id: u32) -> Vec<u8> {
        format!("/keyspaces/tidb/{id}/tidb/store/gcworker/saved_safe_point").into_bytes()
    }

    #[tokio::test]
    async fn scoped_visibility_unimplemented_fallback_is_scoped_sticky_and_strict() {
        let fixture = Fixture::new().await;
        fixture.state.bad.store(5, Ordering::SeqCst);
        fixture
            .state
            .config
            .lock()
            .unwrap()
            .insert("gc_management_type".into(), "keyspace_level".into());
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(1), b"80".to_vec());
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(0), b"60".to_vec());
        fixture.state.etcd.lock().unwrap().insert(
            b"/tidb/store/gcworker/saved_safe_point".to_vec(),
            b"40".to_vec(),
        );
        let pd = fixture.pd("keyspace1", true).await;
        let cache = pd.open_metadata_visibility().await.unwrap();
        assert!(cache.check(79).is_err() && cache.check(80).is_ok());
        assert_eq!(
            *fixture.state.etcd_calls.lock().unwrap(),
            vec![visibility_path(1)]
        );
        let calls = fixture.state.calls.lock().unwrap().len();
        fixture.state.bad.store(0, Ordering::SeqCst);
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(1), b"81".to_vec());
        cache.refresh().await.unwrap();
        assert!(cache.check(80).is_err() && cache.check(81).is_ok());
        assert_eq!(fixture.state.calls.lock().unwrap().len(), calls);
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(1), b"+82".to_vec());
        assert!(cache.refresh().await.is_err());
        assert!(cache.check(80).is_err() && cache.check(81).is_ok());
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .remove(&visibility_path(1));
        cache.refresh().await.unwrap();
        assert!(cache.check(0).is_ok());
        fixture.state.bad.store(5, Ordering::SeqCst);
        let zero = fixture
            .pd("zero", false)
            .await
            .open_metadata_visibility()
            .await
            .unwrap();
        assert!(zero.check(59).is_err() && zero.check(60).is_ok());
        fixture
            .state
            .config
            .lock()
            .unwrap()
            .insert("gc_management_type".into(), "unified".into());
        fixture
            .state
            .config
            .lock()
            .unwrap()
            .insert("safe_point_version".into(), "v2".into());
        let unified = fixture
            .pd("keyspace1", false)
            .await
            .open_metadata_visibility()
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&cache, &unified));
        assert!(unified.check(39).is_err() && unified.check(40).is_ok());
        assert_eq!(
            fixture.state.etcd_calls.lock().unwrap().last().unwrap(),
            b"/tidb/store/gcworker/saved_safe_point"
        );
        fixture
            .state
            .config
            .lock()
            .unwrap()
            .remove("gc_management_type");
        let legacy = fixture
            .pd("zero", false)
            .await
            .open_metadata_visibility()
            .await
            .unwrap();
        assert!(legacy.check(59).is_err() && legacy.check(60).is_ok());
    }

    #[tokio::test]
    async fn scoped_visibility_compatibility_uses_the_authoritative_metadata_group() {
        let fixture = Fixture::new().await;
        let group = Fixture::new().await;
        fixture.state.bad.store(5, Ordering::SeqCst);
        {
            let mut config = fixture.state.config.lock().unwrap();
            config.insert("gc_management_type".into(), "keyspace_level".into());
            config.insert("meta_service_group_id".into(), "group-a".into());
            config.insert(
                "meta_service_group_addrs".into(),
                format!(" , http://{} , ", group.state.address),
            );
        }
        fixture
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(1), b"1".to_vec());
        group
            .state
            .etcd
            .lock()
            .unwrap()
            .insert(visibility_path(1), b"80".to_vec());
        let cache = fixture
            .pd("keyspace1", false)
            .await
            .open_metadata_visibility()
            .await
            .unwrap();
        assert!(cache.check(79).is_err() && cache.check(80).is_ok());
        assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
        assert_eq!(
            *group.state.etcd_calls.lock().unwrap(),
            vec![visibility_path(1)]
        );
    }

    #[tokio::test]
    async fn scoped_visibility_refresh_retains_a_trusted_point_after_failure() {
        let fixture = Fixture::new().await;
        let cache = fixture
            .pd("keyspace1", false)
            .await
            .open_metadata_visibility()
            .await
            .unwrap();
        assert!(cache.check(79).is_err());
        fixture.state.floor_offset.store(10, Ordering::SeqCst);
        cache.refresh().await.unwrap();
        assert!(cache.check(89).is_err() && cache.check(90).is_ok());
        for bad in [6, 1, 2, 3] {
            fixture.state.bad.store(bad, Ordering::SeqCst);
            assert!(cache.refresh().await.is_err());
            assert!(cache.check(89).is_err() && cache.check(90).is_ok());
        }
        fixture.state.bad.store(0, Ordering::SeqCst);
        fixture.state.floor_offset.store(20, Ordering::SeqCst);
        cache.refresh().await.unwrap();
        assert!(cache.check(99).is_err() && cache.check(100).is_ok());
        assert!(fixture.state.etcd_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    #[ignore = "requires genuine NextGen PD/TiKV/TiDB services"]
    async fn native_scoped_metadata_visibility_uses_transaction_floors() {
        let endpoint = std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let mut caches = Vec::new();
        let mut floors = Vec::new();
        for name in ["keyspace1", "SYSTEM"] {
            let mut pd = Pd::connect_keyspace(&endpoint, Default::default(), Some(name))
                .await
                .unwrap();
            let id = pd.codec().id().unwrap();
            let service = format!("ticdc-rs-x206-visibility-{id}-{}", std::process::id());
            let mut floor = 0;
            for _ in 0..5 {
                let state = pd.gc_client.state(pd.cluster_id, id, false).await.unwrap();
                assert!(state.txn_safe_point > state.gc_safe_point);
                floor = state.txn_safe_point;
                if pd
                    .gc_client
                    .set(pd.cluster_id, id, &service, 60, floor)
                    .await
                    .is_ok()
                {
                    break;
                }
            }
            assert!(floor > 0);
            let state = pd.gc_client.state(pd.cluster_id, id, true).await.unwrap();
            assert!(state
                .gc_barriers
                .iter()
                .any(|b| b.barrier_id == service && b.barrier_ts == floor));
            let cache = pd.open_metadata_visibility().await.unwrap();
            assert!(
                matches!(cache.check(floor-1),Err(crate::metadata_visibility::VisibilityError::TooEarly{point,..}) if point==floor)
            );
            assert!(cache.check(floor).is_ok());
            let mut old = crate::metadata::Snapshot::open(pd.clone(), floor - 1)
                .await
                .unwrap();
            let error = tokio::time::timeout(Duration::from_secs(5), old.hash(b"DBs"))
                .await
                .unwrap()
                .unwrap_err();
            assert!(
                error
                    .downcast_ref::<crate::metadata_visibility::VisibilityError>()
                    .is_some(),
                "{error:#}"
            );
            let mut current = crate::metadata::Snapshot::open(pd.clone(), floor)
                .await
                .unwrap();
            let floor_databases =
                tokio::time::timeout(Duration::from_secs(5), current.hash(b"DBs"))
                    .await
                    .unwrap()
                    .unwrap();
            // The initial floor may precede bootstrap. Equality must permit the
            // read, including its then-empty catalog. Independently prove that
            // current metadata reads actually deliver nonempty database rows.
            let now = pd.tso().await.unwrap();
            let read_ts = (now.0 as u64) << 18 | now.1 as u64;
            assert!(read_ts > floor);
            let mut readable = crate::metadata::Snapshot::open(pd.clone(), read_ts)
                .await
                .unwrap();
            let databases = tokio::time::timeout(Duration::from_secs(5), readable.hash(b"DBs"))
                .await
                .unwrap()
                .unwrap();
            assert!(!databases.is_empty());
            assert!(Arc::ptr_eq(
                &cache,
                &pd.open_metadata_visibility().await.unwrap()
            ));
            cache.refresh().await.unwrap();
            assert!(cache.check(floor - 1).is_err() && cache.check(floor).is_ok());
            pd.gc_client
                .delete(pd.cluster_id, id, &service)
                .await
                .unwrap();
            println!("NEXTGEN_SCOPED_VISIBILITY keyspace={} id={} txn_floor={} physical_gc={} databases={} initial_load=true old_snapshot_rejected=true equality_accepted=true read_ts={} floor_databases={}",name,id,floor,state.gc_safe_point,databases.len(),read_ts,floor_databases.len());
            caches.push(cache);
            floors.push(floor);
        }
        assert!(!Arc::ptr_eq(&caches[0], &caches[1]));
        println!(
        "NEXTGEN_SCOPED_VISIBILITY_ISOLATION scopes=2 cache_isolated=true txn_floors={floors:?}"
    );
    }

    #[tokio::test]
    async fn scoped_runtime_config_uses_persisted_identity_before_any_gc_write() {
        let fixture = Fixture::new().await;
        for (name, id) in [("zero", 0), ("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
            let mut config = crate::worker::Config::from_env().unwrap();
            config.pd = fixture.url();
            config.keyspace = Some(super::KeyspaceIdentity {
                name: name.into(),
                id,
            });
            let pd = config.source_pd().await.unwrap();
            assert_eq!(pd.codec().id(), Some(id));
            let mut stale = config.clone();
            stale.keyspace.as_mut().unwrap().id = id ^ 1;
            assert!(stale.source_pd().await.is_err());
            assert!(fixture.protected_points().is_empty());
        }
    }
}
