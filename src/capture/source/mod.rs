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
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    time::Duration,
};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
#[cfg(test)]
include!("inline_tests.rs");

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
#[cfg(test)]
mod range_live_test;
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
include!("inline_tests_2.rs");

#[cfg(test)]
include!("inline_tests_3.rs");


#[derive(Clone, Debug)]
struct Subscription {
    region: metapb::Region,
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
    // Match the pinned Go logpuller transport and negotiate request-scoped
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
                crate::delivery::flush(down, table, end, &mut puller.pipeline, control, pd, jobs).await?;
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
                crate::delivery::flush(down, table, ts - 1, &mut puller.pipeline, control, pd, jobs).await?;
                puller.pipeline.acknowledge(ts - 1).await?;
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
                crate::delivery::flush(down, table, ts, &mut puller.pipeline, control, pd, jobs).await?;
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

#[cfg(test)]
include!("inline_tests_4.rs");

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
        let index = ranges.ordered.partition_point(|(part, _)| part.start <= span.start);
        ranges.unsorted_ends |= ranges.ordered[..index]
            .last()
            .is_some_and(|(part, _)| part.end > span.end)
            || ranges.ordered.get(index).is_some_and(|(part, _)| part.end < span.end);
        ranges.ordered.insert(index, (span, id));
    }

    fn iter(&self) -> impl Iterator<Item = &(Span, u64)> {
        self.0.values().flat_map(|ranges| &ranges.ordered)
    }

    fn intersecting<'a>(&'a self, span: &'a Span) -> impl Iterator<Item = &'a (Span, u64)> {
        let candidates = self.0.get(&span.table_id).map_or(&[][..], |ranges| {
            let end = ranges.ordered.partition_point(|(part, _)| part.start < span.end);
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
        control.stats.source_tables.store(self.data_prefixes.len() as u64, Ordering::Relaxed);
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
                    request,
                    address,
                    retry_at: None,
                    reload: false,
                },
            );
        }
        puller.pump_requests();
        puller.metrics_subscription = Some(crate::ticdc_metrics::Subscription::new(puller.subscriptions.len(), puller.flow.bytes));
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
            let mut pipeline = Pipeline::new_shared(
                ids,
                checkpoint,
                feed,
                &control.sorter_dir,
                control.sorter.clone(),
                control.stats.clone(),
                control.payload_cache.clone(),
            )
            .await?;
            if let Some(manager) = &control.encryption {
                pipeline.store.enable_encryption(manager, pd).await?;
            }
            (pipeline, resume::Coverage::default(), checkpoint)
        };
        let (sender, receiver) = mpsc::channel(8);
        let flow = Flow {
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
            tick: tokio::time::interval(Duration::from_millis(200)),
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
        let mut requests = Vec::new();
        for subscription in self.subscriptions.values_mut() {
            if !subscription.reload && subscription.retry_at.is_some_and(|at| at <= now) {
                requests.push((subscription.address.clone(), subscription.request.clone()));
                subscription.retry_at = None;
            }
        }
        for (address, request) in requests {
            self.queue_request(&address, request)?;
        }
        self.pump_requests();
        Ok(())
    }
    async fn schedule_retry(&mut self, region: u64, reload: bool) -> Result<u64> {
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
        subscription.retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(1));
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
        let reload = error.not_leader.is_some()
            || error.region_not_found.is_some()
            || error.epoch_not_match.is_some();
        let checkpoint = self.schedule_retry(region, reload).await?;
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
            self.schedule_retry(region, true).await?;
        }
        self.pipeline.store.finish().await?;
        log::warn!("retry CDC subscriptions after {failure}");
        Ok(())
    }
    async fn refresh_due(&mut self) -> Result<()> {
        if let Some(result) = self.refresh_tasks.try_join_next() {
            let (due, discovered) = result.context("CDC range lookup task failed")?;
            match discovered {
                Ok(regions) => self.replace_ranges(due, regions).await?,
                Err(error) => {
                    log::warn!("retry CDC range lookup: {error:#}");
                    for id in due {
                        self.subscriptions.get_mut(&id).unwrap().retry_at =
                            Some(tokio::time::Instant::now() + Duration::from_secs(1));
                    }
                }
            }
        }
        if !self.refresh_tasks.is_empty() {
            return Ok(());
        }
        let now = tokio::time::Instant::now();
        let due = self
            .subscriptions
            .iter()
            .filter(|(_, s)| s.reload && s.retry_at.is_some_and(|at| at <= now))
            .map(|(&id, _)| id)
            .collect::<BTreeSet<_>>();
        if due.is_empty() {
            return Ok(());
        }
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
        Ok(())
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
                            if collect {
                                if !self
                                    .pipeline
                                    .push_admitted(event.region_id, row, &mut admit)
                                    .await?
                                {
                                    let checkpoint =
                                        self.schedule_retry(event.region_id, false).await?;
                                    log::info!("received a dropEvent, need to reset the dispatcher; direct feed={} region={} checkpoint={checkpoint}",self.pipeline.feed,event.region_id);
                                    break;
                                }
                            } else {
                                self.pipeline.push(event.region_id, row).await?;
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
            input_event.with_label_values(&["resolved"]).inc_by(resolved_events);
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
                _ = self.tick.tick() => {
                    self.refresh_due().await?;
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
                    let rows = received.message.events.iter().map(|event| match &event.event {
                        Some(Event::Entries(entries)) => entries.entries.len() as u64,
                        _ => 0,
                    }).sum();
                    let bytes = received._charge.bytes + received._batch_charges.iter()
                        .map(|charge| charge.bytes).sum::<u64>();
                    let events = received.message.events.len();
                    if self.collector.is_some() {
                        crate::ticdc_metrics::pipeline::received_events(&received.message, control.collector_sql);
                    }
                    let started = std::time::Instant::now();
                    let previous = self.pipeline.frontier();
                    let result = self.collect_message(received.message,control,|| async {
                        !crate::failpoints::active("ticdc-rs/collector/InjectDropEvent").await
                    }).await;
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
                    // The maintainer keeps idle checkpoint writes on the tick.
                    if control.ordered_transactions {
                        let frontier = control.delivery_frontier(self.pipeline.frontier());
                        if frontier > previous && frontier > self.pipeline.checkpoint
                            && (!control.source_collector
                                || self.pipeline.store.first(frontier).await?.is_some())
                        {
                            control.stats.source_resolved_ts.store(
                                if self.user_tables { self.pipeline.frontier() } else { 0 },
                                Ordering::Relaxed,
                            );
                            return Ok(Some(frontier));
                        }
                    }
                },
            }
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "scoped_gc_test.rs"]
pub(crate) mod scoped_gc_test;
