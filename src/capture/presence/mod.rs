//! Leased native capture registrations and FIFO coordinator election candidates.
//! Owner acquisition is conditional; no other controller's records are replaced.
use crate::etcdserverpb::{
    compare::TargetUnion, kv_client::KvClient, lease_client::LeaseClient, request_op::Request,
    Compare, DeleteRangeRequest, LeaseGrantRequest, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseRevokeRequest, PutRequest, RangeRequest, RangeResponse, RequestOp, ResponseHeader,
    TxnRequest,
};
use anyhow::{bail, ensure, Context, Result};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, oneshot, watch, Mutex},
    task::JoinHandle,
    time::Instant,
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::task::AbortOnDropHandle;
use tonic::transport::Channel;

mod cohort;
pub(crate) mod drain;
mod lease_io;
mod schema;
pub(crate) use schema::SchemaRecord;

const TTL: i64 = 10; // Native ServerConfig.CaptureSessionTTL default.
const RPC: Duration = Duration::from_secs(2);
// Progress batching shares admission; the independent compare cap stays at 120.
pub(crate) const MAX_AUTHORITY_COHORT: usize = 16;

#[derive(Debug)]
pub(crate) struct AssignmentChanged;
impl std::fmt::Display for AssignmentChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("assignment changed")
    }
}
impl std::error::Error for AssignmentChanged {}

#[derive(Debug)]
pub(crate) struct OwnershipChanged(&'static str);
impl std::fmt::Display for OwnershipChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for OwnershipChanged {}

pub(crate) async fn fenced(failed: &mut watch::Receiver<bool>) {
    while !*failed.borrow_and_update() {
        if failed.changed().await.is_err() {
            return;
        }
    }
}
fn compare(key: &[u8], target: i32, value: TargetUnion) -> Compare {
    Compare {
        key: key.to_vec(),
        target,
        target_union: Some(value),
        ..Default::default()
    }
}
fn put(key: &[u8], value: &[u8], lease: i64) -> RequestOp {
    RequestOp {
        request: Some(Request::RequestPut(PutRequest {
            key: key.to_vec(),
            value: value.to_vec(),
            lease,
        })),
    }
}
pub(crate) type AssignmentRecord = Option<(Vec<u8>, u64)>;

fn assignment_snapshot_records(
    keys: &[Vec<u8>],
    responses: Vec<crate::etcdserverpb::ResponseOp>,
) -> Result<Vec<AssignmentRecord>> {
    use crate::etcdserverpb::response_op::Response;
    ensure!(
        !keys.is_empty() && keys.len() <= 128 && keys.len() == responses.len(),
        "invalid assignment snapshot size"
    );
    let mut seen = crate::compat::collections::BTreeSet::new();
    let mut records = Vec::new();
    for (key, response) in keys.iter().zip(responses) {
        ensure!(seen.insert(key), "duplicate assignment snapshot key");
        let Some(Response::ResponseRange(range)) = response.response else {
            bail!("assignment snapshot contains a non-range response");
        };
        ensure!(range.kvs.len() <= 1, "invalid assignment point read");
        let record = range.kvs.into_iter().next();
        if let Some(record) = &record {
            ensure!(
                record.key == *key && record.lease == 0 && record.mod_revision > 0,
                "invalid maintainer assignment record"
            );
        }
        records.push(record.map(|r| (r.value, r.mod_revision as u64)));
    }
    Ok(records)
}

fn assignment_snapshot_checks(
    keys: &[(Vec<u8>, u64)],
    responses: Vec<crate::etcdserverpb::ResponseOp>,
) -> Result<Vec<Compare>> {
    let records = assignment_snapshot_records(
        &keys.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
        responses,
    )?;
    let mut checks = Vec::new();
    for ((key, expected), record) in keys.iter().zip(records) {
        ensure!(*expected <= i64::MAX as u64, "invalid assignment revision");
        if record.as_ref().map_or(0, |(_, r)| *r) != *expected {
            return Err(AssignmentChanged.into());
        }
        checks.push(compare(key, 2, TargetUnion::ModRevision(*expected as i64)));
        if let Some((value, _)) = record {
            checks.push(compare(key, 3, TargetUnion::Value(value)));
        }
    }
    Ok(checks)
}
fn cluster(header: Option<ResponseHeader>) -> Result<u64> {
    let id = header.context("missing etcd response header")?.cluster_id;
    ensure!(id != 0, "missing etcd cluster ID");
    Ok(id)
}
fn current_ownership(header: Option<ResponseHeader>, succeeded: bool, expected: u64) -> Result<()> {
    ensure!(
        cluster(header)? == expected,
        "worker controller ownership changed"
    );
    if !succeeded {
        return Err(OwnershipChanged("worker controller ownership changed").into());
    }
    Ok(())
}
async fn revoke(client: &mut LeaseClient<Channel>, lease: i64) {
    match tokio::time::timeout(RPC, client.lease_revoke(LeaseRevokeRequest { id: lease })).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) if error.code() == tonic::Code::NotFound => {
            log::info!("etcd lease expired or revoked; lease {lease:x} is already absent");
        }
        error => log::warn!(
            "capture lease {lease:x} revoke: {error:?}; unrenewed presence expires by TTL"
        ),
    }
}
pub(crate) struct Presence {
    tls: crate::tls::Transport,
    pub capture_id: String,
    pub client: KvClient<Channel>,
    lease_client: LeaseClient<Channel>,
    lease: i64,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    checks: Vec<Compare>,
    capture_checks: Vec<Compare>,
    etcd_cluster: u64,
    epoch: u64,
    owner_epoch: Option<u64>,
    owner: Vec<u8>,
    prefix: Vec<u8>,
    elected: bool,
    failed: watch::Sender<bool>,
    coordinator_failed: watch::Sender<bool>,
}

#[derive(Clone)]
pub(crate) struct Authority {
    pub(crate) tls: crate::tls::Transport,
    client: KvClient<Channel>,
    lease_client: LeaseClient<Channel>,
    checks: Vec<Compare>,
    pub(crate) etcd_cluster: u64,
    pub(crate) epoch: u64,
    pub(crate) coordinator_epoch: u64,
    pub(crate) capture_id: String,
    pub(crate) local_capture_id: String,
    pub(crate) cdc_cluster: String,
    failed: watch::Sender<bool>,
    ancestors: Vec<watch::Sender<bool>>,
    // Shared only by clones of this exact monitored assignment.
    dml_proof: Option<Arc<Deadline>>,
}

/// Local monotonic expiration. An expired value never grants a grace period.
pub(crate) struct Deadline {
    origin: Instant,
    nanos: std::sync::atomic::AtomicU64,
}
impl Deadline {
    pub(crate) fn expired() -> Self {
        Self {
            origin: Instant::now(),
            nanos: Default::default(),
        }
    }
    pub(crate) fn publish(&self, until: Instant) {
        let nanos = until.saturating_duration_since(self.origin).as_nanos();
        self.nanos.store(
            nanos.try_into().unwrap_or(0),
            std::sync::atomic::Ordering::Release,
        );
    }
    pub(crate) fn valid(&self) -> bool {
        let nanos = self.nanos.load(std::sync::atomic::Ordering::Acquire);
        self.origin.elapsed().as_nanos() < u128::from(nanos)
    }
}

/// Exclusive short-lived admission, with a fresh revision independent of the
/// caller's parent/child epoch. SQL fencing uses this revision after admission.
pub(crate) struct Admission {
    pub(crate) authority: Authority,
    lease_client: LeaseClient<Channel>,
    lease: Option<i64>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}
impl Admission {
    pub(crate) async fn close(&mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        self.authority.fail();
        if let Some(lease) = self.lease.take() {
            revoke(&mut self.lease_client, lease).await;
        }
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.authority.fail();
        if let Some(task) = self.task.take() {
            task.abort();
        }
        if let Some(lease) = self.lease.take() {
            let mut client = self.lease_client.clone();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move { revoke(&mut client, lease).await });
            }
        }
    }
}
struct PendingAssignment(Option<watch::Sender<bool>>);
impl Drop for PendingAssignment {
    fn drop(&mut self) {
        if let Some(failed) = &self.0 {
            failed.send_replace(true);
        }
    }
}
impl Authority {
    /// An owned assignment can atomically update its value and retire exact
    /// related records under the same authority and revision comparisons.
    pub(crate) fn assignment_store(&self, identity: &str) -> ManifestStore {
        ManifestStore {
            client: self.client.clone(),
            checks: self.checks.clone(),
            etcd_cluster: self.etcd_cluster,
            key: self.assignment_key(identity),
            revision: 0,
        }
    }

    /// Coordinator progress has its own durable key and never changes a
    /// maintainer assignment or the desired changefeed manifest revision.
    pub(crate) fn checkpoint_store(&self, identity: &str) -> ManifestStore {
        ManifestStore {
            client: self.client.clone(),
            checks: self.checks.clone(),
            etcd_cluster: self.etcd_cluster,
            key: ManifestStore::checkpoint_key(&self.cdc_cluster, identity),
            revision: 0,
        }
    }
    /// Intersect request-scoped participants. Keep every local failure parent
    /// as well as every durable compare; no member lends another its authority.
    pub(crate) async fn intersect(members: &[Self]) -> Result<Self> {
        ensure!(
            members.len() <= MAX_AUTHORITY_COHORT,
            "authority cohort exceeds member limit"
        );
        let first = members.first().context("empty authority cohort")?;
        let mut joined = first.child();
        joined.checks.clear();
        for member in members {
            ensure!(
                member.etcd_cluster == first.etcd_cluster
                    && member.coordinator_epoch == first.coordinator_epoch
                    && member.capture_id == first.capture_id
                    && member.cdc_cluster == first.cdc_cluster,
                "incompatible authority cohort"
            );
            joined.epoch = joined.epoch.max(member.epoch);
            joined.ancestors.push(member.failed.clone());
            joined.ancestors.extend(member.ancestors.iter().cloned());
            for check in &member.checks {
                if joined.checks.contains(check) {
                    continue;
                }
                ensure!(
                    !joined.checks.iter().any(|prior| prior.key == check.key
                        && prior.range_end == check.range_end
                        && prior.target == check.target),
                    "conflicting authority cohort compares"
                );
                joined.checks.push(check.clone());
                // Leave room for the short-lived admission's own compares.
                ensure!(
                    joined.checks.len() <= 120,
                    "authority cohort exceeds compare limit"
                );
            }
        }
        joined.check().await?;
        Ok(joined)
    }

    fn child(&self) -> Self {
        let mut child = self.clone();
        child.ancestors.push(self.failed.clone());
        child.failed = watch::channel(false).0;
        child.dml_proof = None;
        child
    }

    pub(crate) async fn admit(&self, role: &str) -> Result<Admission> {
        Ok(self.admission(role, true).await?.unwrap())
    }
    pub(crate) async fn try_admit(&self, role: &str) -> Result<Option<Admission>> {
        self.admission(role, false).await
    }
    async fn admission(&self, role: &str, wait: bool) -> Result<Option<Admission>> {
        use sha2::{Digest, Sha256};
        let key = format!(
            "/tidb/ticdc-rs/{}/admissions/{:x}",
            self.cdc_cluster,
            Sha256::digest(role.as_bytes())
        )
        .into_bytes();
        loop {
            self.check().await?;
            let response = tokio::time::timeout(
                RPC,
                self.client.clone().range(RangeRequest {
                    key: key.clone(),
                    ..Default::default()
                }),
            )
            .await??
            .into_inner();
            ensure!(
                cluster(response.header)? == self.etcd_cluster && response.kvs.len() <= 1,
                "DDL admission cluster or key changed"
            );
            if let Some(held) = response.kvs.first() {
                ensure!(
                    held.key == key && held.lease != 0,
                    "admission must hold a leased key"
                );
                if !wait {
                    return Ok(None);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            let mut client = self.lease_client.clone();
            let granted_at = Instant::now();
            let grant = tokio::time::timeout(
                RPC,
                client.lease_grant(LeaseGrantRequest { ttl: TTL, id: 0 }),
            )
            .await??
            .into_inner();
            ensure!(
                cluster(grant.header)? == self.etcd_cluster && grant.id != 0 && grant.ttl > 0,
                "invalid admission lease"
            );
            let (stop, mut cancel) = watch::channel(false);
            let mut admission = Admission {
                authority: self.child(),
                lease_client: client,
                lease: Some(grant.id),
                stop,
                task: None,
            };
            let value = uuid::Uuid::new_v4().as_bytes().to_vec();
            let mut checks = self.checks.clone();
            checks.push(compare(&key, 0, TargetUnion::Version(0)));
            let response = tokio::time::timeout(
                RPC,
                self.client.clone().txn(TxnRequest {
                    compare: checks,
                    success: vec![put(&key, &value, grant.id)],
                    failure: vec![],
                }),
            )
            .await
            .context("admission commit timed out")??
            .into_inner();
            let header = response.header.context("missing admission header")?;
            ensure!(
                cluster(Some(header))? == self.etcd_cluster,
                "admission cluster changed"
            );
            if !response.succeeded {
                admission.close().await;
                if !wait {
                    return Ok(None);
                }
                continue;
            }
            ensure!(header.revision > 0, "invalid admission revision");
            admission.authority.epoch = header.revision as u64;
            admission.authority.checks.extend([
                compare(&key, 2, TargetUnion::ModRevision(header.revision)),
                compare(&key, 3, TargetUnion::Value(value)),
                compare(&key, 4, TargetUnion::Lease(grant.id)),
            ]);
            let (ready, confirmed) = oneshot::channel();
            let keep = admission.lease_client.clone();
            let mut retire = admission.lease_client.clone();
            let kv = self.client.clone();
            let authority = admission.authority.clone();
            let ownership = authority.checks.clone();
            admission.task = Some(lease_io::handle()?.spawn(async move {
                let result = tokio::select! {biased;
                    _=fenced(&mut cancel)=>return,
                    result=keep_alive(keep,kv,LeaseTiming { id: grant.id, ttl: grant.ttl, granted_at },authority.etcd_cluster,Arc::new(Mutex::new(ownership)),ready)=>result,
                };
                if let Err(error) = result {
                    authority.fail();
                    log::warn!("DDL admission lost: {error:#}");
                    revoke(&mut retire, grant.id).await;
                }
            }));
            tokio::time::timeout(RPC * 2, confirmed)
                .await
                .context("admission lease was not confirmed")??;
            return Ok(Some(admission));
        }
    }
    /// Bind a child operation to an exact durable parent or routing hint.
    /// Absence is compared too, so a concurrently installed hint wins.
    pub(crate) async fn bind_assignment(&self, feed: &str, revision: u64) -> Result<Self> {
        let value = self.assignment(feed).await?;
        if value.as_ref().map_or(0, |(_, r)| *r) != revision {
            return Err(AssignmentChanged.into());
        }
        let mut authority = self.child();
        authority.checks.push(compare(
            &self.assignment_key(feed),
            2,
            TargetUnion::ModRevision(revision as i64),
        ));
        if let Some((value, _)) = value {
            authority.checks.push(compare(
                &self.assignment_key(feed),
                3,
                TargetUnion::Value(value),
            ));
        }
        Ok(authority)
    }
    /// Observe related routing keys in one snapshot. Each value and revision
    /// remains a precondition of every later ownership check and write.
    pub(crate) async fn bind_assignments(&self, feeds: &[(String, u64)]) -> Result<Self> {
        ensure!(
            !feeds.is_empty() && feeds.len() <= 128,
            "assignment binding batch exceeds etcd transaction limit"
        );
        let keys = feeds
            .iter()
            .map(|(feed, revision)| (self.assignment_key(feed), *revision))
            .collect::<Vec<_>>();
        let responses = self
            .assignment_snapshot(&keys.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>())
            .await?;
        let checks = assignment_snapshot_checks(&keys, responses)?;
        ensure!(
            self.checks.len().saturating_add(checks.len()) <= 120,
            "assignment binding batch exceeds compare limit"
        );
        let mut authority = self.child();
        authority.checks.extend(checks);
        Ok(authority)
    }

    /// Fresh, bounded placement observations. A caller must still bind each
    /// returned revision when it assigns or executes the selected work.
    pub(crate) async fn assignments(&self, feeds: &[String]) -> Result<Vec<AssignmentRecord>> {
        let keys = feeds
            .iter()
            .map(|feed| self.assignment_key(feed))
            .collect::<Vec<_>>();
        let responses = self.assignment_snapshot(&keys).await?;
        assignment_snapshot_records(&keys, responses)
    }

    /// Pin a complete catalog's placement revisions, including absent keys.
    /// A mod revision uniquely identifies the value; using one compare per
    /// key keeps 64 explicitly placed tables within etcd's transaction limit.
    pub(crate) async fn bind_assignment_revisions(&self, feeds: &[(String, u64)]) -> Result<Self> {
        ensure!(
            !feeds.is_empty()
                && feeds.len() <= 128
                && self.checks.len().saturating_add(feeds.len()) <= 120
                && feeds
                    .iter()
                    .all(|(_, revision)| *revision <= i64::MAX as u64),
            "assignment revision cohort exceeds compare limit"
        );
        if !self.assignments_unchanged(feeds).await? {
            return Err(AssignmentChanged.into());
        }
        let mut authority = self.child();
        authority
            .checks
            .extend(feeds.iter().map(|(feed, revision)| {
                compare(
                    &self.assignment_key(feed),
                    2,
                    TargetUnion::ModRevision(*revision as i64),
                )
            }));
        Ok(authority)
    }

    async fn assignment_snapshot(
        &self,
        keys: &[Vec<u8>],
    ) -> Result<Vec<crate::etcdserverpb::ResponseOp>> {
        ensure!(
            !keys.is_empty() && keys.len() <= 128,
            "assignment snapshot exceeds etcd transaction limit"
        );
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                success: keys
                    .iter()
                    .map(|key| RequestOp {
                        request: Some(Request::RequestRange(RangeRequest {
                            key: key.clone(),
                            ..Default::default()
                        })),
                    })
                    .collect(),
                ..Default::default()
            }),
        )
        .await
        .context("assignment binding snapshot timed out")??
        .into_inner();
        ensure!(
            response.succeeded && cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        Ok(response.responses)
    }
    /// A feed-wide window may use default placement only while every table
    /// hint is absent. Bind absence atomically, without fencing the capture
    /// when a concurrent explicit move wins.
    #[cfg(test)]
    pub(crate) async fn bind_absent_assignments(&self, feeds: &[String]) -> Result<Self> {
        ensure!(
            feeds.len() <= 64 && self.checks.len().saturating_add(feeds.len()) <= 120,
            "assignment absence cohort exceeds compare limit"
        );
        let mut authority = self.child();
        for feed in feeds {
            authority.checks.push(compare(
                &self.assignment_key(feed),
                2,
                TargetUnion::ModRevision(0),
            ));
        }
        authority.check().await?;
        Ok(authority)
    }
    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.failed.subscribe()
    }
    pub(crate) fn assignment_key(&self, feed: &str) -> Vec<u8> {
        use sha2::{Digest, Sha256};
        format!(
            "/tidb/ticdc-rs/{}/maintainers/{:x}",
            self.cdc_cluster,
            Sha256::digest(feed.as_bytes())
        )
        .into_bytes()
    }
    // A large redo row can occupy the data workers for longer than one
    // RPC. Poll the point read and its timer beside the lease transport,
    // keeping the original deadline and cancelling it if the caller exits.
    fn read_assignment(&self, key: Vec<u8>) -> Result<AbortOnDropHandle<Result<RangeResponse>>> {
        let deadline = Instant::now() + RPC;
        let mut client = self.client.clone();
        let task = lease_io::handle()?.spawn(async move {
            let request = RangeRequest {
                key,
                ..Default::default()
            };
            let response = tokio::time::timeout_at(deadline, client.range(request))
                .await
                .context("maintainer assignment read timed out")??;
            Ok(response.into_inner())
        });
        Ok(AbortOnDropHandle::new(task))
    }
    pub(crate) async fn assignment(&self, feed: &str) -> Result<Option<(Vec<u8>, u64)>> {
        let key = self.assignment_key(feed);
        let response = self
            .read_assignment(key.clone())?
            .await
            .context("maintainer assignment read task failed")??;
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        ensure!(response.kvs.len() <= 1, "invalid assignment point read");
        response
            .kvs
            .into_iter()
            .next()
            .map(|v| {
                ensure!(
                    v.key == key && v.lease == 0 && v.mod_revision > 0,
                    "invalid maintainer assignment record"
                );
                Ok((v.value, v.mod_revision as u64))
            })
            .transpose()
    }
    /// A read-only batch compare avoids one RPC per idle SQL pool. A false
    /// result is an expected assignment change and does not fence this capture.
    pub(crate) async fn assignments_unchanged(&self, feeds: &[(String, u64)]) -> Result<bool> {
        ensure!(
            feeds.len() <= 128,
            "assignment compare batch exceeds etcd transaction limit"
        );
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: feeds
                    .iter()
                    .map(|(feed, revision)| {
                        compare(
                            &self.assignment_key(feed),
                            2,
                            TargetUnion::ModRevision(*revision as i64),
                        )
                    })
                    .collect(),
                ..Default::default()
            }),
        )
        .await
        .context("SQL pool assignment compare timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        Ok(response.succeeded)
    }
    /// Invalidate exactly this admitted delivery assignment after its
    /// physical dispatcher has been retired. The full child authority (role,
    /// value, capture, parent and routing bindings) is the CAS precondition.
    /// A stale retirement cannot delete a replacement or a sibling.
    pub(crate) async fn invalidate_bound_assignment(
        &self,
        role: &str,
        revision: u64,
    ) -> Result<()> {
        let key = self.assignment_key(role);
        ensure!(
            revision > 0
                && revision <= i64::MAX as u64
                && self.epoch == revision
                && self.checks.contains(&compare(
                    &key,
                    2,
                    TargetUnion::ModRevision(revision as i64)
                ))
                && self.checks.iter().any(|check| check.key == key
                    && check.target == 3
                    && matches!(&check.target_union, Some(TargetUnion::Value(_)))),
            "retired delivery assignment is not bound to this authority"
        );
        self.check().await?;
        let mut pending = PendingAssignment(Some(self.failed.clone()));
        let reply = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: self.checks.clone(),
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key,
                        ..Default::default()
                    })),
                }],
                failure: vec![],
            }),
        )
        .await
        .context("retired delivery invalidation timed out; outcome uncertain")??
        .into_inner();
        ensure!(
            cluster(reply.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        pending.0.take();
        if !reply.succeeded {
            return Err(AssignmentChanged.into());
        }
        self.fail();
        Ok(())
    }
    async fn checks_with_capture(&self, capture: &str) -> Result<Vec<Compare>> {
        let target = format!(
            "/tidb/cdc/{}/__cdc_meta__/capture/{capture}",
            self.cdc_cluster
        )
        .into_bytes();
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().range(RangeRequest {
                key: target.clone(),
                ..Default::default()
            }),
        )
        .await??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        let target = response
            .kvs
            .into_iter()
            .next()
            .context("maintainer capture is absent")?;
        ensure!(target.lease != 0, "maintainer capture has no lease");
        let mut checks = self.checks.clone();
        checks.extend([
            compare(
                &target.key,
                1,
                TargetUnion::CreateRevision(target.create_revision),
            ),
            compare(&target.key, 4, TargetUnion::Lease(target.lease)),
            compare(&target.key, 3, TargetUnion::Value(target.value)),
        ]);
        Ok(checks)
    }

    // A reused assignment still needs to fence the remote executor. The
    // assignment key itself survives the executor's registration lease.
    pub(crate) async fn bind_capture(&self, capture: &str) -> Result<Self> {
        let mut bound = self.child();
        bound.checks = self.checks_with_capture(capture).await?;
        Ok(bound)
    }

    pub(crate) async fn assign(
        &self,
        feed: &str,
        value: Vec<u8>,
        capture: &str,
    ) -> Result<Authority> {
        self.assign_with_admission(feed, value, capture, &[]).await
    }
    // Admission compares belong to this transaction only. Keeping them in the
    // returned writer would fence unrelated live tasks whenever drain changes.
    async fn assign_with_admission(
        &self,
        feed: &str,
        value: Vec<u8>,
        capture: &str,
        admission: &[Compare],
    ) -> Result<Authority> {
        self.check().await?;
        let mut checks = self.checks_with_capture(capture).await?;
        let key = self.assignment_key(feed);
        let old = self.assignment(feed).await?.map_or(0, |(_, r)| r as i64);
        let mut commit_checks = checks.clone();
        commit_checks.push(compare(&key, 2, TargetUnion::ModRevision(old)));
        commit_checks.extend_from_slice(admission);
        ensure!(
            commit_checks.len() <= 120,
            "assignment admission exceeds compare limit"
        );
        let mut pending = PendingAssignment(Some(self.failed.clone()));
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: commit_checks,
                success: vec![put(&key, &value, 0)],
                failure: vec![],
            }),
        )
        .await
        .context("maintainer assignment commit timed out; outcome uncertain")??
        .into_inner();
        let header = response.header.context("missing assignment header")?;
        ensure!(
            cluster(Some(header))? == self.etcd_cluster,
            "etcd cluster changed"
        );
        if !response.succeeded {
            // A declined compare writes nothing and may leave the global
            // revision unchanged. Its outcome is known, so preserve the root
            // and report the stale authority before validating a new epoch.
            pending.0.take();
            if !admission.is_empty() {
                // A concurrent drain update is an ordinary scheduling retry,
                // not a loss of this capture or coordinator's authority.
                self.check().await?;
                return Err(AssignmentChanged.into());
            }
            return Err(OwnershipChanged("worker controller ownership changed").into());
        }
        ensure!(
            header.revision > old && header.revision > self.coordinator_epoch as i64,
            "invalid assignment revision"
        );
        pending.0.take();
        current_ownership(Some(header), response.succeeded, self.etcd_cluster)?;
        checks.push(compare(&key, 2, TargetUnion::ModRevision(header.revision)));
        checks.push(compare(&key, 3, TargetUnion::Value(value)));
        let mut authority = self.child();
        authority.checks = checks;
        authority.epoch = header.revision as u64;
        Ok(authority)
    }
    pub(crate) async fn assigned(
        &self,
        feed: &str,
        revision: u64,
        coordinator: &str,
        coordinator_epoch: u64,
    ) -> Result<Authority> {
        self.assigned_with(feed, revision, |_| {
            Ok((coordinator.to_owned(), coordinator_epoch, ()))
        })
        .await
        .map(|(authority, ())| authority)
    }

    /// Decode the expected coordinator from the very same role value we
    /// fence. A separate point read would observe a different etcd snapshot.
    pub(crate) async fn assigned_with<T>(
        &self,
        feed: &str,
        revision: u64,
        decode: impl FnOnce(&[u8]) -> Result<(String, u64, T)>,
    ) -> Result<(Authority, T)> {
        let key = self.assignment_key(feed);
        let owner_prefix =
            format!("/tidb/cdc/{}/__cdc_meta__/owner", self.cdc_cluster).into_bytes();
        // Read both records under this registration in one snapshot. The final
        // child check below still fences a change after this transaction.
        let response = async {
            if *self.failed.borrow() || self.ancestors.iter().any(|parent| *parent.borrow()) {
                return Err(OwnershipChanged("controller or parent operation is fenced").into());
            }
            let response = tokio::time::timeout(
                RPC,
                self.client.clone().txn(TxnRequest {
                    compare: self.checks.clone(),
                    success: vec![
                        RequestOp {
                            request: Some(Request::RequestRange(RangeRequest {
                                key: key.clone(),
                                ..Default::default()
                            })),
                        },
                        RequestOp {
                            request: Some(Request::RequestRange(RangeRequest {
                                key: owner_prefix.clone(),
                                range_end: crate::discovery::prefix_end(&owner_prefix),
                                sort_order: 1,
                                sort_target: 2,
                                limit: 1,
                                ..Default::default()
                            })),
                        },
                    ],
                    failure: vec![],
                }),
            )
            .await
            .context("assignment ownership read timed out")??
            .into_inner();
            current_ownership(response.header, response.succeeded, self.etcd_cluster)?;
            Ok::<_, anyhow::Error>(response)
        }
        .await;
        if response.is_err() {
            self.fail();
        }
        let mut responses = response?.responses.into_iter();
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(assignment)) =
            responses.next().and_then(|op| op.response)
        else {
            bail!("missing assignment range response");
        };
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(owners)) =
            responses.next().and_then(|op| op.response)
        else {
            bail!("missing coordinator range response");
        };
        ensure!(
            responses.next().is_none() && assignment.kvs.len() <= 1 && owners.kvs.len() <= 1,
            "invalid assignment ownership read"
        );
        let assignment = assignment.kvs.into_iter().next().ok_or(AssignmentChanged)?;
        ensure!(
            assignment.key == key && assignment.lease == 0 && assignment.mod_revision > 0,
            "invalid maintainer assignment record"
        );
        if assignment.mod_revision as u64 != revision {
            return Err(AssignmentChanged.into());
        }
        let value = assignment.value;
        let (coordinator, coordinator_epoch, decoded) = decode(&value)?;
        let owner = owners
            .kvs
            .into_iter()
            .next()
            .context("coordinator is absent")?;
        ensure!(
            owner.key.starts_with(&owner_prefix)
                && owner.value == coordinator.as_bytes()
                && owner.create_revision as u64 == coordinator_epoch,
            "coordinator changed"
        );
        let mut authority = self.child();
        authority.checks.extend([
            compare(
                &owner.key,
                1,
                TargetUnion::CreateRevision(owner.create_revision),
            ),
            compare(&owner.key, 4, TargetUnion::Lease(owner.lease)),
            compare(&owner.key, 3, TargetUnion::Value(owner.value)),
            compare(
                &self.assignment_key(feed),
                2,
                TargetUnion::ModRevision(revision as i64),
            ),
            compare(&self.assignment_key(feed), 3, TargetUnion::Value(value)),
        ]);
        authority.capture_id = coordinator;
        authority.coordinator_epoch = coordinator_epoch;
        authority.epoch = revision;
        authority.check().await?;
        Ok((authority, decoded))
    }
    pub(crate) async fn captures(&self) -> Result<Vec<(String, String)>> {
        self.check().await?;
        let mut client = self.client.clone();
        let (owner, captures) = crate::discovery::members(&mut client, &self.cdc_cluster).await?;
        ensure!(owner == self.capture_id.as_bytes(), "coordinator changed");
        let mut captures = captures
            .into_iter()
            .map(|c| {
                Ok((
                    c["id"].as_str().context("capture ID missing")?.to_owned(),
                    c["address"]
                        .as_str()
                        .context("capture address missing")?
                        .to_owned(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        captures.sort();
        Ok(captures)
    }
    fn coordinator_range(&self) -> RangeRequest {
        let prefix = format!("/tidb/cdc/{}/__cdc_meta__/owner", self.cdc_cluster).into_bytes();
        RangeRequest {
            range_end: crate::discovery::prefix_end(&prefix),
            key: prefix,
            sort_order: 1,
            sort_target: 2,
            limit: 1,
            ..Default::default()
        }
    }
    pub(crate) async fn verify_coordinator(&self, capture: &str, epoch: u64) -> Result<()> {
        let response =
            tokio::time::timeout(RPC, self.client.clone().range(self.coordinator_range()))
                .await
                .context("coordinator verification timed out")??
                .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        ensure!(
            response.kvs.first().is_some_and(
                |key| key.value == capture.as_bytes() && key.create_revision as u64 == epoch
            ),
            "event subscription coordinator is stale"
        );
        Ok(())
    }
    /// Read placement and the elected coordinator under the current local
    /// ownership fences, at a single etcd revision. A stale peer or placement
    /// must not fence a capture whose own ownership is still current.
    pub(crate) async fn coordinator_assignments(
        &self,
        capture: &str,
        epoch: u64,
        feeds: &[String],
        revisions_only: bool,
    ) -> Result<Vec<AssignmentRecord>> {
        use crate::etcdserverpb::response_op::Response;
        ensure!(
            !feeds.is_empty() && feeds.len() < 128,
            "coordinator assignment snapshot exceeds etcd transaction limit"
        );
        if *self.failed.borrow() || self.ancestors.iter().any(|parent| *parent.borrow()) {
            self.fail();
            return Err(OwnershipChanged("controller or parent operation is fenced").into());
        }
        let keys: Vec<_> = feeds.iter().map(|feed| self.assignment_key(feed)).collect();
        let owner = self.coordinator_range();
        let owner_prefix = owner.key.clone();
        let range = |request| RequestOp {
            request: Some(Request::RequestRange(request)),
        };
        let mut reads = vec![range(owner)];
        reads.extend(keys.iter().map(|key| {
            range(RangeRequest {
                key: key.clone(),
                keys_only: revisions_only,
                ..Default::default()
            })
        }));
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: self.checks.clone(),
                success: reads,
                failure: vec![],
            }),
        )
        .await
        .context("coordinator assignment snapshot timed out")??
        .into_inner();
        if let Err(error) =
            current_ownership(response.header, response.succeeded, self.etcd_cluster)
        {
            self.fail();
            return Err(error);
        }
        let mut responses = response.responses.into_iter();
        let Some(Response::ResponseRange(owners)) = responses.next().and_then(|op| op.response)
        else {
            bail!("missing coordinator snapshot response");
        };
        ensure!(
            matches!(owners.kvs.as_slice(), [owner]
                if owner.key.starts_with(&owner_prefix)
                    && owner.value == capture.as_bytes() && owner.create_revision as u64 == epoch),
            "event subscription coordinator is stale"
        );
        assignment_snapshot_records(&keys, responses.collect())
    }
    pub(crate) fn fail(&self) {
        self.failed.send_replace(true);
    }
    pub(crate) fn is_fenced(&self) -> bool {
        *self.failed.borrow() || self.ancestors.iter().any(|parent| *parent.borrow())
    }
    /// Only install on an assignment whose owner runs the 500 ms monitor.
    /// Children binding additional keys must establish their own proof.
    pub(crate) fn monitor_dml(mut self) -> Self {
        self.dml_proof = Some(Arc::new(Deadline::expired()));
        self
    }

    pub(crate) async fn check_dml(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(OwnershipChanged("controller or parent operation is fenced").into());
        }
        if self.dml_proof.as_ref().is_some_and(|proof| proof.valid()) {
            return Ok(());
        }
        // Unmonitored callers and a stalled monitor require positive readback.
        self.check().await
    }

    pub(crate) async fn check(&self) -> Result<()> {
        let result = async {
            if self.is_fenced() {
                return Err(OwnershipChanged("controller or parent operation is fenced").into());
            }
            let deadline = Instant::now() + RPC;
            read_ownership(
                &mut self.client.clone(),
                &self.checks,
                self.etcd_cluster,
                deadline,
            )
            .await?;
            if let Some(proof) = &self.dml_proof {
                // Measure from request send, never from a delayed response.
                proof.publish(deadline);
            }
            if self.is_fenced() {
                return Err(OwnershipChanged("controller or parent operation is fenced").into());
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            self.fail();
        }
        result
    }
}

/// Durable controller state, separate from leased discovery records. A commit
/// must still own both records and the revision it originally read. An
/// uncertain reply is fatal to the caller; a successor reads the committed key.
#[derive(Clone)]
pub(crate) struct ManifestStore {
    client: KvClient<Channel>,
    checks: Vec<Compare>,
    etcd_cluster: u64,
    key: Vec<u8>,
    revision: i64,
}

#[derive(Clone)]
pub(crate) struct Record {
    pub key: Vec<u8>,
    pub revision: i64,
    pub value: Option<Vec<u8>>,
}

pub(crate) const MANIFEST_BYTES: usize = 1 << 20;

impl ManifestStore {
    pub(crate) async fn standalone(pd: &crate::source::Pd, key: Vec<u8>) -> Result<Self> {
        let mut client = KvClient::new(pd.etcd_channel());
        let response = tokio::time::timeout(
            RPC,
            client.range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            }),
        )
        .await
        .context("standalone checkpoint lookup timed out")??
        .into_inner();
        Ok(Self {
            client,
            checks: vec![],
            etcd_cluster: cluster(response.header)?,
            key,
            revision: 0,
        })
    }

    /// Enumerate native records without authorizing any mutation by absence.
    /// The owner and manifest revision fence both this read and later point-CAS
    /// writes; a new key is left intact for the next adoption pass.
    pub(crate) async fn read_prefix(
        &self,
        key: Vec<u8>,
        allow_leased: bool,
    ) -> Result<Vec<Record>> {
        ensure!(
            key.ends_with(b"/"),
            "native metadata prefix must end with '/'"
        );
        let (revision, range) = self
            .read_native_range(RangeRequest {
                range_end: crate::discovery::prefix_end(&key),
                key: key.clone(),
                limit: 129,
                ..Default::default()
            })
            .await?;
        ensure!(
            range.kvs.len() < 129,
            "native metadata prefix exceeds the bounded adoption limit"
        );
        let mut keys = crate::compat::collections::BTreeSet::new();
        let mut bytes = 0usize;
        let mut records = Vec::new();
        for value in range.kvs {
            bytes = bytes
                .saturating_add(value.key.len())
                .saturating_add(value.value.len());
            ensure!(
                value.key.starts_with(&key)
                    && keys.insert(value.key.clone())
                    && value.mod_revision > 0
                    && value.mod_revision <= revision
                    && (allow_leased || value.lease == 0)
                    && bytes <= 1 << 20,
                "invalid, leased, or oversized native metadata prefix"
            );
            records.push(Record {
                key: value.key,
                revision: value.mod_revision,
                value: Some(value.value),
            });
        }
        Ok(records)
    }
    async fn read_native_range(
        &self,
        request: RangeRequest,
    ) -> Result<(i64, crate::etcdserverpb::RangeResponse)> {
        let mut checks = self.checks.clone();
        checks.push(compare(
            &self.key,
            2,
            TargetUnion::ModRevision(self.revision),
        ));
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: checks,
                success: vec![RequestOp {
                    request: Some(Request::RequestRange(request)),
                }],
                failure: vec![],
            }),
        )
        .await
        .context("native metadata prefix read timed out")??
        .into_inner();
        let header = response
            .header
            .context("missing native metadata range header")?;
        let revision = header.revision;
        ensure!(
            cluster(Some(header))? == self.etcd_cluster && response.succeeded && revision > 0,
            "manifest revision or controller ownership changed during prefix read"
        );
        let mut responses = response.responses.into_iter();
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(range)) =
            responses.next().and_then(|op| op.response)
        else {
            bail!("missing native metadata prefix response");
        };
        ensure!(
            responses.next().is_none(),
            "unexpected native metadata range response"
        );
        Ok((revision, range))
    }

    /// A key-only page discovers native records across keyspaces without
    /// loading unrelated metadata or removing the ownership fence.
    pub(crate) async fn native_key_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
    ) -> Result<(Vec<Vec<u8>>, bool)> {
        let mut start = after.unwrap_or(prefix).to_vec();
        if after.is_some() {
            ensure!(
                start.starts_with(prefix),
                "invalid native metadata page cursor"
            );
            start.push(0);
        }
        let (_, range) = self
            .read_native_range(RangeRequest {
                key: start.clone(),
                range_end: crate::discovery::prefix_end(prefix),
                keys_only: true,
                sort_order: 1, // ASCEND; range pagination uses byte-sorted keys.
                limit: 128,
                ..Default::default()
            })
            .await?;
        ensure!(
            range.kvs.len() <= 128,
            "invalid native metadata key page size"
        );
        let mut keys = Vec::with_capacity(range.kvs.len());
        for value in range.kvs {
            ensure!(
                value.key.starts_with(prefix)
                    && value.key >= start
                    && keys.last().is_none_or(|previous| previous < &value.key),
                "invalid native metadata key page ordering"
            );
            keys.push(value.key);
        }
        let more = keys.len() == 128;
        Ok((keys, more))
    }

    /// Read a configuration record under the same owner and manifest revision
    /// that will authorize its later mutation.
    pub(crate) async fn read_record(&self, key: Vec<u8>) -> Result<Record> {
        let mut checks = self.checks.clone();
        checks.push(compare(
            &self.key,
            2,
            TargetUnion::ModRevision(self.revision),
        ));
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: checks,
                success: vec![RequestOp {
                    request: Some(Request::RequestRange(RangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    })),
                }],
                failure: vec![],
            }),
        )
        .await
        .context("native configuration read timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster && response.succeeded,
            "manifest revision or controller ownership changed during configuration read"
        );
        let mut responses = response.responses.into_iter();
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(range)) =
            responses.next().and_then(|op| op.response)
        else {
            bail!("missing native configuration range response");
        };
        ensure!(
            responses.next().is_none() && range.kvs.len() <= 1,
            "invalid native configuration point read"
        );
        match range.kvs.into_iter().next() {
            Some(value) => {
                ensure!(
                    value.key == key && value.mod_revision > 0 && value.lease == 0,
                    "invalid or leased native configuration"
                );
                Ok(Record {
                    key,
                    revision: value.mod_revision,
                    value: Some(value.value),
                })
            }
            None => Ok(Record {
                key,
                revision: 0,
                value: None,
            }),
        }
    }
    pub(crate) async fn clear(&mut self) -> Result<()> {
        if self.revision == 0 {
            return Ok(());
        }
        let mut checks = self.checks.clone();
        checks.push(compare(
            &self.key,
            2,
            TargetUnion::ModRevision(self.revision),
        ));
        let response = tokio::time::timeout(
            RPC,
            self.client.txn(TxnRequest {
                compare: checks,
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(
                        crate::etcdserverpb::DeleteRangeRequest {
                            key: self.key.clone(),
                            ..Default::default()
                        },
                    )),
                }],
                failure: vec![],
            }),
        )
        .await
        .context("checkpoint removal timed out; outcome uncertain")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster && response.succeeded,
            "checkpoint revision or controller ownership changed"
        );
        self.revision = 0;
        Ok(())
    }
    pub(crate) fn revision(&self) -> u64 {
        self.revision as u64
    }
    pub(crate) async fn load(&mut self) -> Result<Option<Vec<u8>>> {
        let response = tokio::time::timeout(
            RPC,
            self.client.range(RangeRequest {
                key: self.key.clone(),
                ..Default::default()
            }),
        )
        .await
        .context("shared manifest read timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed during manifest read"
        );
        ensure!(
            response.kvs.len() <= 1,
            "invalid shared manifest point read"
        );
        if let Some(value) = response.kvs.into_iter().next() {
            ensure!(
                value.key == self.key && value.mod_revision > 0 && value.lease == 0,
                "invalid or leased shared manifest"
            );
            self.revision = value.mod_revision;
            Ok(Some(value.value))
        } else {
            self.revision = 0;
            Ok(None)
        }
    }
    pub(crate) async fn commit(&mut self, value: Vec<u8>) -> Result<()> {
        self.commit_records(value, vec![]).await
    }

    pub(crate) async fn commit_at_manifest(
        &mut self,
        value: Vec<u8>,
        manifest: Option<&Self>,
    ) -> Result<()> {
        Self::commit_progress(vec![(self, value)], manifest).await
    }

    /// Every checkpoint shares the ownership fence and the manifest revision,
    /// while retaining its own mod_revision. Only a confirmed txn advances them.
    pub(crate) async fn commit_progress(
        mut updates: Vec<(&mut Self, Vec<u8>)>,
        manifest: Option<&Self>,
    ) -> Result<()> {
        let (first, value) = updates.pop().context("empty checkpoint batch")?;
        let mut records = Vec::with_capacity(updates.len());
        for (store, bytes) in &mut updates {
            ensure!(
                store.etcd_cluster == first.etcd_cluster && store.checks == first.checks,
                "different checkpoint owners"
            );
            records.push((
                Record {
                    key: store.key.clone(),
                    revision: store.revision,
                    value: None,
                },
                Some(std::mem::take(bytes)),
            ));
        }
        let mut request = first.prepare_records(&value, records)?;
        if let Some(manifest) = manifest {
            ensure!(
                manifest.etcd_cluster == first.etcd_cluster,
                "different manifest cluster"
            );
            request.compare.push(compare(
                &manifest.key,
                2,
                TargetUnion::ModRevision(manifest.revision),
            ));
        }
        ensure!(
            request.compare.len() <= 128 && prost::Message::encoded_len(&request) <= MANIFEST_BYTES,
            ManifestCapacity("checkpoint batch exceeds etcd limits")
        );
        let start = std::time::Instant::now();
        let result = first.commit_prepared(request).await;
        crate::ticdc_metrics::pipeline::progress_commit(result.is_ok(), start.elapsed());
        result?;
        for (store, _) in updates {
            store.revision = first.revision;
        }
        Ok(())
    }

    /// Configuration projections and their Rust execution state share one CAS.
    /// A concurrent native metadata edit must never be overwritten by a stale
    /// controller, including one whose manifest itself has not changed.
    pub(crate) async fn commit_records(
        &mut self,
        value: Vec<u8>,
        records: Vec<(Record, Option<Vec<u8>>)>,
    ) -> Result<()> {
        let request = self.prepare_records(&value, records)?;
        self.commit_prepared(request).await
    }

    pub(crate) fn prepare_records(
        &self,
        value: &[u8],
        records: Vec<(Record, Option<Vec<u8>>)>,
    ) -> Result<TxnRequest> {
        // Leave room for etcd transaction framing under its default 1.5 MiB
        // request limit. Never split an atomic manifest into partial writes.
        ensure!(
            value.len() <= MANIFEST_BYTES,
            ManifestCapacity("shared manifest exceeds 1 MiB")
        );
        let mut checks = self.checks.clone();
        checks.push(compare(
            &self.key,
            2,
            TargetUnion::ModRevision(self.revision),
        ));
        let mut success = vec![put(&self.key, value, 0)];
        let mut bytes = value.len();
        let mut keys = crate::compat::collections::BTreeSet::new();
        for (record, value) in records {
            ensure!(
                record.key != self.key && keys.insert(record.key.clone()),
                "duplicate configuration transaction key"
            );
            checks.push(compare(
                &record.key,
                2,
                TargetUnion::ModRevision(record.revision),
            ));
            success.push(match value {
                Some(value) => {
                    bytes = bytes
                        .saturating_add(record.key.len())
                        .saturating_add(value.len());
                    put(&record.key, &value, 0)
                }
                None => RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: record.key,
                        ..Default::default()
                    })),
                },
            });
        }
        ensure!(
            bytes <= MANIFEST_BYTES && checks.len().max(success.len()) <= 128,
            ManifestCapacity("atomic manifest and configuration transaction exceeds etcd limits")
        );
        Ok(TxnRequest {
            compare: checks,
            success,
            failure: vec![],
        })
    }

    pub(crate) fn checkpoint_key(cluster: &str, identity: &str) -> Vec<u8> {
        use sha2::{Digest, Sha256};
        format!(
            "/tidb/ticdc-rs/{cluster}/checkpoints/{:x}",
            Sha256::digest(identity.as_bytes())
        )
        .into_bytes()
    }

    pub(crate) async fn commit_prepared(&mut self, request: TxnRequest) -> Result<()> {
        ensure!(
            self.try_commit_prepared(request).await?,
            "shared manifest revision or controller ownership changed"
        );
        Ok(())
    }

    /// Only an explicit failed comparison is safe to retry. An ambiguous
    /// timeout or transport failure must fence the original writer.
    pub(crate) async fn try_commit_prepared(&mut self, request: TxnRequest) -> Result<bool> {
        let response = tokio::time::timeout(RPC, self.client.txn(request))
            .await
            .context("shared manifest commit timed out; outcome uncertain")??
            .into_inner();
        let header = response.header.context("missing manifest commit header")?;
        ensure!(
            cluster(Some(header))? == self.etcd_cluster,
            "etcd cluster changed during manifest commit"
        );
        if !response.succeeded {
            return Ok(false);
        }
        ensure!(
            header.revision > self.revision,
            "invalid shared manifest commit revision"
        );
        self.revision = header.revision;
        Ok(true)
    }
}

#[derive(Debug)]
pub(crate) struct ManifestCapacity(&'static str);

impl std::fmt::Display for ManifestCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ManifestCapacity {}
#[cfg(test)]
impl ManifestStore {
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

impl Presence {
    pub(crate) fn session_lease(&self) -> (LeaseClient<Channel>, i64) {
        (self.lease_client.clone(), self.lease)
    }

    pub(crate) fn registration(&self) -> Authority {
        let mut authority = self.authority_unchecked();
        authority.checks = self.capture_checks.clone();
        authority.epoch = self.epoch;
        authority.coordinator_epoch = self.epoch;
        authority
    }
    pub(crate) fn authority(&self) -> Result<Authority> {
        ensure!(self.elected, "capture has not become coordinator");
        // A retired coordinator fences its own work without invalidating the
        // stable capture registration used by services across elections.
        let mut authority = self.authority_unchecked().child();
        authority.ancestors.push(self.coordinator_failed.clone());
        Ok(authority)
    }
    pub(crate) fn coordinator_failure(&self) -> watch::Sender<bool> {
        self.coordinator_failed.clone()
    }
    pub(crate) async fn candidate_current(&self) -> Result<bool> {
        if *self.coordinator_failed.borrow() {
            self.registration().check().await?;
            return Ok(false);
        }
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: self.checks.clone(),
                success: vec![],
                failure: vec![],
            }),
        )
        .await
        .context("coordinator candidate check timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed during candidate check"
        );
        if !response.succeeded {
            // A missing candidate retires only its coordinator generation.
            // Registration loss still fences the entire capture immediately.
            self.registration().check().await?;
        }
        Ok(response.succeeded)
    }
    pub(crate) fn manifest(&self, cdc_cluster: &str, source_cluster: u64) -> ManifestStore {
        ManifestStore {
            client: self.client.clone(),
            checks: self.checks.clone(),
            etcd_cluster: self.etcd_cluster,
            // Native CLI enumerates every cluster below /tidb/cdc. Keeping
            // durable Rust state outside that discovery prefix avoids phantom
            // clusters after their last leased capture has gone away.
            key: format!("/tidb/ticdc-rs/{cdc_cluster}/manifest/{source_cluster}").into_bytes(),
            revision: 0,
        }
    }
    #[cfg(test)]
    pub(crate) async fn register_with_ttl(
        pd: &str,
        cdc_cluster: &str,
        address: &str,
        failed: watch::Sender<bool>,
        tls: crate::tls::Transport,
        capture_session_ttl: i64,
    ) -> Result<Self> {
        ensure!(
            capture_session_ttl >= 5,
            "capture session TTL must be at least 5 seconds"
        );
        let connections = crate::source::endpoints::Connections::connect(pd, tls.clone()).await?;
        Self::register_bound_with_ttl(
            connections,
            cdc_cluster,
            address,
            failed,
            tls,
            capture_session_ttl,
        )
        .await
    }
    pub(crate) async fn register_bound_with_ttl(
        connections: crate::source::endpoints::Connections,
        cdc_cluster: &str,
        address: &str,
        failed: watch::Sender<bool>,
        tls: crate::tls::Transport,
        capture_session_ttl: i64,
    ) -> Result<Self> {
        ensure!(
            capture_session_ttl >= 5,
            "capture session TTL must be at least 5 seconds"
        );
        // Bind the channel's background transport to the same runtime as its
        // heartbeats. Moving only the keepalive future still leaves I/O on the
        // potentially busy data runtime.
        let channel = lease_io::handle()?
            .spawn(async move { connections.channel().await })
            .await
            .context("lease I/O connection task failed")??;
        let mut client = KvClient::new(channel.clone()).max_decoding_message_size(64 << 20);
        let mut lease_client = LeaseClient::new(channel);
        let capture_id = uuid::Uuid::new_v4().to_string();
        let prefix = format!("/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner").into_bytes();
        let capture =
            format!("/tidb/cdc/{cdc_cluster}/__cdc_meta__/capture/{capture_id}").into_bytes();
        let value = serde_json::to_vec(&json!({"id":capture_id,"address":address,
            "version":crate::native_create::VERSION,"git-hash":"","deploy-path":std::env::current_exe()?.parent().context("missing executable directory")?.to_string_lossy(),
            "start-timestamp":SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),"is-new-arch":true}))?;
        {
            let granted_at = Instant::now();
            let grant = tokio::time::timeout(
                RPC,
                lease_client.lease_grant(LeaseGrantRequest {
                    ttl: capture_session_ttl,
                    id: 0,
                }),
            )
            .await
            .context("etcd lease grant timed out")??
            .into_inner();
            ensure!(
                grant.error.is_empty() && grant.id != 0 && grant.ttl >= 5,
                "invalid etcd lease grant: {}",
                grant.error
            );
            let etcd_cluster = cluster(grant.header)?;
            let suffix = if grant.id < 0 {
                format!("-{:x}", grant.id.unsigned_abs())
            } else {
                format!("{:x}", grant.id)
            };
            let mut owner = prefix.clone();
            owner.push(b'/');
            owner.extend_from_slice(suffix.as_bytes());
            // Register mode and capture under the same lease. Comparing the
            // entire opposite prefix in this transaction also fences concurrent
            // first starts, before a coordinator has published its manifest.
            let txn = crate::sorter::SORTER_TXN;
            let mode = format!("/tidb/ticdc-rs/{cdc_cluster}/sorter-mode");
            let marker = format!("{mode}/{txn}/{capture_id}");
            let opposite = format!("{mode}/{}/", !txn);
            let request = TxnRequest {
                compare: vec![
                    Compare {
                        range_end: crate::discovery::prefix_end(opposite.as_bytes()),
                        ..compare(opposite.as_bytes(), 0, TargetUnion::Version(0))
                    },
                    compare(&owner, 0, TargetUnion::Version(0)),
                    compare(&capture, 0, TargetUnion::Version(0)),
                ],
                success: vec![
                    put(marker.as_bytes(), capture_id.as_bytes(), grant.id),
                    put(&capture, &value, grant.id),
                    put(&owner, capture_id.as_bytes(), grant.id),
                ],
                failure: vec![],
            };
            let acquired = tokio::time::timeout(RPC, client.txn(request)).await;
            let response = match acquired {
                Ok(Ok(response)) => response.into_inner(),
                error => {
                    revoke(&mut lease_client, grant.id).await;
                    bail!("capture registration failed: {error:?}");
                }
            };
            if cluster(response.header)? != etcd_cluster {
                revoke(&mut lease_client, grant.id).await;
                bail!("etcd cluster changed during capture registration");
            }
            if response.succeeded {
                let epoch = response
                    .header
                    .context("missing owner transaction header")?
                    .revision;
                ensure!(epoch > 0, "invalid owner election revision");
                let checks = vec![
                    compare(&owner, 1, TargetUnion::CreateRevision(epoch)),
                    compare(&owner, 4, TargetUnion::Lease(grant.id)),
                    compare(
                        &owner,
                        3,
                        TargetUnion::Value(capture_id.as_bytes().to_vec()),
                    ),
                    compare(&capture, 1, TargetUnion::CreateRevision(epoch)),
                    compare(&capture, 4, TargetUnion::Lease(grant.id)),
                    compare(&capture, 3, TargetUnion::Value(value.clone())),
                    compare(marker.as_bytes(), 4, TargetUnion::Lease(grant.id)),
                ];
                let (stop, mut cancel) = watch::channel(false);
                let (ready, confirmed) = oneshot::channel();
                let keep = lease_client.clone();
                let kv = client.clone();
                let lease = grant.id;
                let ttl = grant.ttl;
                let ownership = checks.clone();
                let capture_checks = checks[3..].to_vec();
                // The capture lease survives coordinator retirement. Admissions
                // use the full authority in their separate keepalive below.
                let keep_checks = Arc::new(Mutex::new(capture_checks.clone()));
                let controller_failed = failed.clone();
                let task = lease_io::handle()?.spawn(async move {
                    let result = tokio::select! { biased;
                        _=fenced(&mut cancel)=>return,
                        result=keep_alive(keep,kv, LeaseTiming { id: lease, ttl, granted_at },etcd_cluster,keep_checks,ready)=>result,
                    };
                    if let Err(error) = result {
                        log::error!("etcd session done; capture ownership lost: {error:#}");
                        failed.send_replace(true);
                    }
                });
                let mut presence = Self {
                    tls,
                    capture_id,
                    client,
                    lease_client,
                    lease,
                    stop,
                    task: Some(task),
                    checks: ownership,
                    capture_checks,
                    etcd_cluster,
                    epoch: epoch as u64,
                    owner_epoch: Some(epoch as u64),
                    owner,
                    prefix,
                    elected: false,
                    failed: controller_failed,
                    coordinator_failed: watch::channel(false).0,
                };
                if !matches!(tokio::time::timeout(RPC * 2, confirmed).await, Ok(Ok(()))) {
                    presence.close().await;
                    bail!("capture lease was not confirmed before readiness");
                }
                log::info!(
                    "registered capture {}, CDC cluster {cdc_cluster}, lease {lease:x}",
                    presence.capture_id
                );
                return Ok(presence);
            }
            revoke(&mut lease_client, grant.id).await;
            bail!("capture registration conflict: check that all live captures use the same sorter-txn build feature and previous leases have expired");
        }
    }
    pub(crate) async fn try_lead(&mut self) -> Result<bool> {
        if self.owner_epoch.is_some() && !self.candidate_current().await? {
            self.resign().await?;
        }
        if self.owner_epoch.is_none() {
            let mut pending = PendingAssignment(Some(self.failed.clone()));
            let mut checks = self.capture_checks.clone();
            checks.push(compare(&self.owner, 0, TargetUnion::Version(0)));
            let response = tokio::time::timeout(
                RPC,
                self.client.txn(TxnRequest {
                    compare: checks,
                    success: vec![put(&self.owner, self.capture_id.as_bytes(), self.lease)],
                    failure: vec![],
                }),
            )
            .await
            .context("coordinator requeue timed out; outcome uncertain")??
            .into_inner();
            let header = response
                .header
                .context("missing coordinator requeue header")?;
            ensure!(
                cluster(Some(header))? == self.etcd_cluster,
                "etcd cluster changed during coordinator requeue"
            );
            if !response.succeeded {
                pending.0.take();
                self.registration().check().await?;
                // A foreign record at our candidate key is never replaced.
                return Ok(false);
            }
            ensure!(
                header.revision > self.epoch as i64,
                "invalid coordinator requeue revision"
            );
            self.owner_epoch = Some(header.revision as u64);
            self.checks = vec![
                compare(&self.owner, 1, TargetUnion::CreateRevision(header.revision)),
                compare(&self.owner, 4, TargetUnion::Lease(self.lease)),
                compare(
                    &self.owner,
                    3,
                    TargetUnion::Value(self.capture_id.as_bytes().to_vec()),
                ),
            ];
            self.checks.extend(self.capture_checks.clone());
            // Never reset the old generation's signal: retained authorities
            // must stay fenced after this capture wins another election.
            self.coordinator_failed = watch::channel(false).0;
            pending.0.take();
        }
        if !self.candidate_current().await? {
            return Ok(false);
        }
        let response = tokio::time::timeout(
            RPC,
            self.client.range(RangeRequest {
                key: self.prefix.clone(),
                range_end: crate::discovery::prefix_end(&self.prefix),
                sort_order: 1,
                sort_target: 2,
                limit: 1,
                ..Default::default()
            }),
        )
        .await
        .context("coordinator election read timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed during election"
        );
        self.elected = response.kvs.first().is_some_and(|key| {
            key.key == self.owner
                && Some(key.create_revision as u64) == self.owner_epoch
                && key.value == self.capture_id.as_bytes()
        });
        Ok(self.elected)
    }
    pub(crate) async fn withdraw_candidate(&mut self) -> Result<()> {
        if self.owner_epoch.is_some() {
            self.resign().await?;
        }
        Ok(())
    }
    pub(crate) async fn resign(&mut self) -> Result<()> {
        ensure!(
            self.owner_epoch.is_some(),
            "capture has no election candidate"
        );
        self.coordinator_failed.send_replace(true);
        if crate::failpoints::active("ticdc-rs/server/resign-failed").await {
            bail!("failpoint injected coordinator resignation failure");
        }
        let mut pending = PendingAssignment(Some(self.failed.clone()));
        let response = tokio::time::timeout(
            RPC,
            self.client.txn(TxnRequest {
                compare: self.checks.clone(),
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: self.owner.clone(),
                        ..Default::default()
                    })),
                }],
                failure: vec![],
            }),
        )
        .await
        .context("coordinator resignation timed out; outcome uncertain")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed during coordinator resignation"
        );
        if !response.succeeded {
            // Deletion/replacement already fenced the old coordinator. Keep
            // serving only when the unchanged capture registration is proven.
            self.registration().check().await?;
        }
        self.elected = false;
        self.owner_epoch = None;
        self.checks = self.capture_checks.clone();
        pending.0.take();
        Ok(())
    }
    fn authority_unchecked(&self) -> Authority {
        Authority {
            tls: self.tls.clone(),
            client: self.client.clone(),
            lease_client: self.lease_client.clone(),
            checks: self.checks.clone(),
            etcd_cluster: self.etcd_cluster,
            epoch: self.owner_epoch.unwrap_or(self.epoch),
            coordinator_epoch: self.owner_epoch.unwrap_or(self.epoch),
            capture_id: self.capture_id.clone(),
            local_capture_id: self.capture_id.clone(),
            cdc_cluster: String::from_utf8(self.prefix.clone())
                .unwrap()
                .strip_prefix("/tidb/cdc/")
                .unwrap()
                .strip_suffix("/__cdc_meta__/owner")
                .unwrap()
                .to_owned(),
            failed: self.failed.clone(),
            ancestors: Vec::new(),
            dml_proof: None,
        }
    }
    pub(crate) async fn close(&mut self) {
        self.close_after(std::future::ready(())).await;
    }

    /// Let accepted requests finish checking the registration before revoking
    /// it. Stop keepalives first so a stalled client cannot prolong the lease.
    pub(crate) async fn close_after(&mut self, drained: impl std::future::Future) {
        self.stop.send_replace(true);
        let mut failed = self.failed.subscribe();
        tokio::select! {
            biased;
            _ = fenced(&mut failed) => (),
            _ = drained => (),
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        revoke(&mut self.lease_client, self.lease).await;
    }
}

#[cfg(test)]
impl Presence {
    pub(crate) async fn register(
        pd: &str,
        cdc_cluster: &str,
        address: &str,
        failed: watch::Sender<bool>,
    ) -> Result<Self> {
        Self::register_with(pd, cdc_cluster, address, failed, Default::default()).await
    }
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

impl Drop for Presence {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let mut client = self.lease_client.clone();
            let lease = self.lease;
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    revoke(&mut client, lease).await;
                });
            }
        }
    }
}
fn check_keepalive(response: LeaseKeepAliveResponse, lease: i64, etcd_cluster: u64) -> Result<()> {
    ensure!(
        cluster(response.header)? == etcd_cluster,
        "etcd cluster changed during capture keepalive"
    );
    ensure!(response.id == lease, "etcd capture lease identity changed");
    ensure!(response.ttl > 0, "etcd lease expired");
    Ok(())
}

fn retryable_transport(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::Cancelled
            | tonic::Code::Unknown
            | tonic::Code::DeadlineExceeded
    )
}

// This transaction is read-only. Never use the retry loop for a transaction
// containing puts/deletes: an uncertain write must still fence its caller.
async fn read_ownership(
    client: &mut KvClient<Channel>,
    checks: &[Compare],
    etcd_cluster: u64,
    deadline: Instant,
) -> Result<()> {
    tokio::time::timeout_at(deadline, async {
        loop {
            match client
                .txn(TxnRequest {
                    compare: checks.to_vec(),
                    success: vec![],
                    failure: vec![],
                })
                .await
            {
                Ok(response) => {
                    let response = response.into_inner();
                    return current_ownership(response.header, response.succeeded, etcd_cluster);
                }
                Err(status) if retryable_transport(&status) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(status) => return Err(status.into()),
            }
        }
    })
    .await
    .context("worker ownership check timed out")?
}

// After readiness the read-only comparison may use the time before the next
// renewal. Bound it even for long custom TTLs. It never supplies a DML proof.
fn keepalive_check_deadline(
    started: Instant,
    next: Instant,
    expires: Instant,
    initial: bool,
) -> Instant {
    let deadline = if initial {
        started + RPC
    } else {
        next.clamp(started + RPC, started + RPC * 2)
    };
    expires.min(deadline)
}

struct LeaseTiming {
    id: i64,
    ttl: i64,
    granted_at: Instant,
}

async fn keep_alive(
    mut lease_client: LeaseClient<Channel>,
    mut client: KvClient<Channel>,
    timing: LeaseTiming,
    etcd_cluster: u64,
    checks: Arc<Mutex<Vec<Compare>>>,
    ready: oneshot::Sender<()>,
) -> Result<()> {
    let LeaseTiming {
        id: lease,
        ttl,
        granted_at,
    } = timing;
    let mut expires = granted_at + Duration::from_secs(ttl as u64);
    let mut ready = Some(ready);
    loop {
        ensure!(
            Instant::now() < expires,
            "etcd lease confirmation deadline elapsed"
        );
        let (requests, incoming) = mpsc::channel(1);
        let mut sent_at = Instant::now();
        requests.send(LeaseKeepAliveRequest { id: lease }).await?;
        let stream = tokio::time::timeout_at(
            expires.min(sent_at + RPC),
            lease_client.lease_keep_alive(ReceiverStream::new(incoming)),
        )
        .await;
        match stream {
            Ok(Ok(stream)) => {
                let mut responses = stream.into_inner();
                loop {
                    let response = match tokio::time::timeout_at(
                        expires.min(Instant::now() + RPC),
                        responses.message(),
                    )
                    .await
                    {
                        Ok(Ok(Some(response))) => response,
                        Ok(Err(status)) if !retryable_transport(&status) => {
                            return Err(status.into())
                        }
                        _ => break,
                    };
                    // A late response cannot revive an authority whose last
                    // confirmed lease deadline has already elapsed.
                    ensure!(
                        Instant::now() < expires,
                        "etcd lease confirmation deadline elapsed"
                    );
                    let confirmed_ttl = response.ttl;
                    check_keepalive(response, lease, etcd_cluster)?;
                    // The server renews after this request was sent. Using its
                    // send time avoids extending the lease by network latency.
                    expires = sent_at + Duration::from_secs(confirmed_ttl.min(ttl) as u64);
                    ensure!(
                        Instant::now() < expires,
                        "etcd lease confirmation deadline elapsed"
                    );
                    let next =
                        sent_at + Duration::from_secs((confirmed_ttl.min(ttl) / 3).max(1) as u64);
                    let ownership = checks.lock().await;
                    let started = Instant::now();
                    let deadline =
                        keepalive_check_deadline(started, next, expires, ready.is_some());
                    read_ownership(&mut client, &ownership, etcd_cluster, deadline).await?;
                    ensure!(
                        Instant::now() < expires,
                        "etcd lease confirmation deadline elapsed"
                    );
                    crate::ticdc_metrics::CAPTURE
                        .etcd_health
                        .observe(started.elapsed().as_secs_f64());
                    drop(ownership);
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(());
                    }
                    tokio::time::sleep_until(next).await;
                    ensure!(
                        Instant::now() < expires,
                        "etcd lease confirmation deadline elapsed"
                    );
                    sent_at = Instant::now();
                    if requests
                        .send(LeaseKeepAliveRequest { id: lease })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
            Ok(Err(status)) if !retryable_transport(&status) => return Err(status.into()),
            _ => {}
        }
        // Reopen only the same lease, within its last confirmed deadline.
        // Expiry, foreign headers and failed ownership compares return above.
        tokio::time::sleep_until(expires.min(Instant::now() + Duration::from_millis(50))).await;
    }
}

#[cfg(test)]
pub(crate) use assignment_tests::test_coordinator_assignment;

#[cfg(test)]
mod session_ttl_tests {
    use super::*;

    #[tokio::test]
    async fn capture_session_ttl_rejects_invalid_values_before_connecting() {
        let (failed, _) = watch::channel(false);
        let result = Presence::register_with_ttl(
            "not-a-PD-endpoint",
            "invalid-ttl",
            "127.0.0.1:1",
            failed,
            Default::default(),
            4,
        )
        .await;
        assert!(result
            .err()
            .unwrap()
            .to_string()
            .contains("at least 5 seconds"));
    }

    async fn granted_ttl(endpoint: &str, lease: i64) -> i64 {
        let response: serde_json::Value = reqwest::Client::new()
            .post(format!("{endpoint}/v3/lease/timetolive"))
            .timeout(Duration::from_secs(3))
            .json(&json!({"ID": lease.to_string()}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        response["grantedTTL"].as_str().unwrap().parse().unwrap()
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn capture_session_ttl_is_used_by_pd_without_changing_admission_ttl() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("capture-ttl-{}", uuid::Uuid::new_v4());
        let (failed, _) = watch::channel(false);
        let mut custom = Presence::register_with_ttl(
            &endpoint,
            &cluster,
            "127.0.0.1:1",
            failed,
            Default::default(),
            20,
        )
        .await
        .unwrap();
        assert_eq!(granted_ttl(&endpoint, custom.lease).await, 20);
        assert!(custom.try_lead().await.unwrap());
        let authority = custom.authority().unwrap();
        let mut admission = authority
            .admission("capture-ttl", true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(granted_ttl(&endpoint, admission.lease.unwrap()).await, 10);
        let (failed, _) = watch::channel(false);
        let mut default = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed)
            .await
            .unwrap();
        assert_eq!(granted_ttl(&endpoint, default.lease).await, 10);
        custom.registration().check().await.unwrap();
        authority.check().await.unwrap();
        admission.authority.check().await.unwrap();
        admission.close().await;

        let registration = default.registration();
        let mut stopping = default.stop.subscribe();
        let (drained, pending) = oneshot::channel();
        let shutdown = tokio::spawn(async move { default.close_after(pending).await });
        fenced(&mut stopping).await;
        registration.check().await.unwrap();
        drained.send(()).unwrap();
        shutdown.await.unwrap();
        assert!(registration.check().await.is_err());

        // Real ownership loss must bypass the wait for pending requests.
        custom.registration().fail();
        tokio::time::timeout(RPC, custom.close_after(std::future::pending::<()>()))
            .await
            .expect("a fenced capture waited for a client to drain");
        println!("CAPTURE_DRAIN_COMPLETE registration_retained=true fenced_wait_skipped=true");
        println!(
        "NATIVE_CAPTURE_TTL_CONFIG_COMPLETE capture_ttl=20 default_capture_ttl=10 admission_ttl=10"
    );
    }
}

#[cfg(test)]
mod failover_tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Member {
        url: String,
        pid: u32,
        start_ticks: u64,
    }

    fn signal(member: &Member, name: &str) {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", member.pid)).unwrap();
        let fields = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .collect::<Vec<_>>();
        assert_eq!(
            fields[19].parse::<u64>().unwrap(),
            member.start_ticks,
            "owned PD process changed"
        );
        assert!(std::process::Command::new("kill")
            .args([name, &member.pid.to_string()])
            .status()
            .unwrap()
            .success());
    }

    async fn records(endpoint: &str, prefix: &[u8]) -> Vec<crate::mvccpb::KeyValue> {
        let channel = crate::tls::Transport::default()
            .channel(endpoint)
            .await
            .unwrap();
        KvClient::new(channel)
            .range(RangeRequest {
                key: prefix.to_vec(),
                range_end: crate::discovery::prefix_end(prefix),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs
    }

    async fn timestamp(pd: &mut crate::source::Pd) {
        // PD can reject a request while the selected member is shutting down.
        // Check read availability within the existing PD RPC deadline; never let
        // this test's recovery loop extend a caller's Region refresh operation.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if pd.tso().await.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires three owned PD members, one foreign PD and exact process identities"]
    async fn capture_and_admission_keep_their_leases_across_pd_member_loss_and_fence_after_deadline(
    ) {
        let members: Vec<Member> =
            serde_json::from_str(&std::env::var("BLACKHOLE_TEST_PD_MEMBERS").unwrap()).unwrap();
        assert_eq!(members.len(), 3);
        let foreign = std::env::var("BLACKHOLE_TEST_FOREIGN_PD").unwrap();
        let down = std::env::var("BLACKHOLE_TEST_DOWN_PD").unwrap();
        let discovery = crate::source::Pd::connect(&members[0].url).await.unwrap();
        let mut client = crate::pdpb::pd_client::PdClient::new(discovery.etcd_channel());
        let response = client
            .get_members(crate::pdpb::GetMembersRequest::default())
            .await
            .unwrap()
            .into_inner();
        let leader = response.leader.unwrap();
        let target = members
            .iter()
            .find(|member| {
                !leader.client_urls.iter().any(|url| {
                    reqwest::Url::parse(url).unwrap() == reqwest::Url::parse(&member.url).unwrap()
                })
            })
            .unwrap();
        let endpoints = format!("{down},{},{foreign}", target.url);
        let mut config = crate::worker::Config::from_env().unwrap();
        config.pd = endpoints;
        let mut pd = config.connect_pd().await.unwrap();
        assert_eq!(pd.cluster_id, discovery.cluster_id);
        let foreign_pd = crate::source::Pd::connect(&foreign).await.unwrap();
        assert_ne!(pd.cluster_id, foreign_pd.cluster_id);
        let cluster = format!("pd-failover-{}", uuid::Uuid::new_v4());
        let prefix = format!("/tidb/cdc/{cluster}/");
        assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
        let (fatal, failed) = watch::channel(false);
        let mut presence = Presence::register_bound_with_ttl(
            pd.connections.clone(),
            &cluster,
            "127.0.0.1:1",
            fatal,
            Default::default(),
            20,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let authority = presence.authority().unwrap();
        let mut admission = authority
            .admission("pd-failover", true)
            .await
            .unwrap()
            .unwrap();
        let lease = presence.lease;
        let admission_lease = admission.lease.unwrap();
        let revision = presence.epoch;
        assert_eq!(
            reqwest::Url::parse(&pd.connections.connected().unwrap()).unwrap(),
            reqwest::Url::parse(&target.url).unwrap()
        );
        signal(target, "-TERM");
        // More than the original capture TTL: the same native records must have
        // been renewed through another member, without re-registering the capture.
        let until = Instant::now() + Duration::from_secs(23);
        while Instant::now() < until {
            authority.check().await.unwrap();
            admission.authority.check().await.unwrap();
            timestamp(&mut pd).await;
            let reopened = config.clone().connect_pd().await.unwrap();
            assert_eq!(reopened.cluster_id, discovery.cluster_id);
            assert!(!*failed.borrow());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(presence.lease, lease);
        assert_eq!(admission.lease, Some(admission_lease));
        assert_ne!(
            reqwest::Url::parse(&pd.connections.connected().unwrap()).unwrap(),
            reqwest::Url::parse(&target.url).unwrap()
        );
        let survivor = members
            .iter()
            .find(|member| member.pid != target.pid)
            .unwrap();
        let rows = records(&survivor.url, prefix.as_bytes()).await;
        assert!(rows
            .iter()
            .any(|row| row.key.ends_with(presence.capture_id.as_bytes())
                && row.lease == lease
                && row.create_revision as u64 == revision));
        assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
        config
            .connect_pd()
            .await
            .unwrap()
            .label_metadata()
            .await
            .unwrap();
        let mut foreign_config = config.clone();
        foreign_config.pd = foreign.clone();
        assert!(foreign_config
            .connect_pd()
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("changed after source binding"));
        let lost_at = Instant::now();
        for member in members.iter().filter(|member| member.pid != target.pid) {
            signal(member, "-STOP");
        }
        let mut capture_failed = failed.clone();
        let mut admission_failed = admission.authority.subscribe();
        tokio::time::timeout(Duration::from_secs(22), async {
            tokio::join!(fenced(&mut capture_failed), fenced(&mut admission_failed));
        })
        .await
        .unwrap();
        assert!(lost_at.elapsed() <= Duration::from_secs(22));
        for member in members.iter().filter(|member| member.pid != target.pid) {
            signal(member, "-CONT");
        }
        // Successful connectivity cannot revive either of the fenced authorities.
        let restored = Instant::now() + Duration::from_secs(20);
        while pd.tso().await.is_err() {
            assert!(Instant::now() < restored, "PD quorum did not recover");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(authority.check().await.is_err());
        assert!(admission.authority.check().await.is_err());
        assert!(*failed.borrow());
        assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
        admission.close().await;
        presence.close().await;
        println!("NATIVE_PD_FAILOVER_COMPLETE unavailable_first_seed=true killed_active_follower=true same_capture_lease=true same_admission_lease=true renewed_beyond_capture_ttl=true foreign_cluster_unmodified=true deadline_fenced=true authority_never_revived=true");
        println!("NATIVE_PD_SOURCE_BINDING_COMPLETE new_worker_clients_keep_source=true changed_seed_list_rejected=true metadata_HTTP_uses_bound_cluster=true");
    }
}

#[cfg(test)]
mod resignation_tests {
    use super::*;

    #[test]
    fn periodic_ownership_reads_can_use_the_remaining_renewal_interval() {
        let sent = Instant::now();
        let next = sent + Duration::from_secs(3);
        let expires = sent + Duration::from_secs(10);
        let started = sent + Duration::from_millis(50);
        assert_eq!(
            keepalive_check_deadline(started, next, expires, true),
            started + RPC
        );
        // The default ten-second lease can tolerate a 2.3 s linearizable
        // read after renewal without postponing the next heartbeat.
        let periodic = keepalive_check_deadline(started, next, expires, false);
        assert!(periodic > started + Duration::from_millis(2300));
        assert_eq!(periodic, next);
    }

    #[test]
    fn renewal_checks_bound_long_intervals_and_never_extend_the_lease() {
        let now = Instant::now();
        let next = now + Duration::from_secs(20);
        let expires = now + Duration::from_secs(60);
        assert_eq!(
            keepalive_check_deadline(now, next, expires, false),
            now + RPC * 2
        );
        // A delayed keepalive response still leaves the normal RPC budget,
        // unless the lease itself runs out first.
        assert_eq!(
            keepalive_check_deadline(now, now, expires, false),
            now + RPC
        );
        let short = now + Duration::from_millis(100);
        for initial in [false, true] {
            assert_eq!(keepalive_check_deadline(now, now, short, initial), short);
        }
    }

    #[test]
    fn keepalive_acknowledgements_preserve_distinct_fencing_causes() {
        let response = || LeaseKeepAliveResponse {
            header: Some(ResponseHeader {
                cluster_id: 7,
                ..Default::default()
            }),
            id: 9,
            ttl: 10,
        };
        check_keepalive(response(), 9, 7).unwrap();
        let mut expired = response();
        expired.ttl = 0;
        assert_eq!(
            check_keepalive(expired, 9, 7).unwrap_err().to_string(),
            "etcd lease expired"
        );
        let mut foreign = response();
        foreign.ttl = 0;
        assert!(check_keepalive(foreign, 9, 8)
            .unwrap_err()
            .to_string()
            .contains("etcd cluster changed"));
        assert!(check_keepalive(response(), 8, 7)
            .unwrap_err()
            .to_string()
            .contains("lease identity changed"));
        let mut missing = response();
        missing.header = None;
        assert!(check_keepalive(missing, 9, 7).is_err());
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn owner_candidate_loss_preserves_registration_and_never_revives_old_authority_on_real_etcd(
    ) {
        async fn erase(presence: &mut Presence, key: Vec<u8>) {
            presence
                .client
                .txn(TxnRequest {
                    success: vec![RequestOp {
                        request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key,
                            ..Default::default()
                        })),
                    }],
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("owner-loss-test-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = watch::channel(false);
        let (failed_b, failure_b) = watch::channel(false);
        let mut a = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let capture_epoch = registration.epoch;
        let old = a.authority().unwrap();
        let candidate = a.owner.clone();
        erase(&mut a, candidate.clone()).await;
        assert!(!a.candidate_current().await.unwrap());
        assert!(old.check().await.is_err());
        // Cross a real heartbeat interval after external candidate deletion.
        // Capture registration and its original revision must remain usable.
        tokio::time::sleep(Duration::from_secs(4)).await;
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow());
        a.resign().await.unwrap();
        assert!(b.try_lead().await.unwrap());
        assert!(!a.try_lead().await.unwrap());
        assert_eq!(a.registration().epoch, capture_epoch);
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.coordinator_epoch > old.coordinator_epoch);
        current.check().await.unwrap();
        assert!(old.check().await.is_err());
        registration.check().await.unwrap();

        // Replacement must retire old authority without deleting or borrowing
        // the foreign record. A new candidate is admitted only after removal.
        a.client
            .txn(TxnRequest {
                success: vec![put(&candidate, b"foreign-candidate", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!a.candidate_current().await.unwrap());
        a.resign().await.unwrap();
        assert!(!a.try_lead().await.unwrap());
        assert!(current.check().await.is_err());
        let foreign = a
            .client
            .range(RangeRequest {
                key: candidate.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(foreign.len(), 1);
        assert_eq!(foreign[0].value, b"foreign-candidate");
        assert_eq!(foreign[0].lease, 0);
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        registration.check().await.unwrap();
        erase(&mut a, candidate).await;
        assert!(a.try_lead().await.unwrap());
        let newest = a.authority().unwrap();
        newest.check().await.unwrap();
        assert!(old.check().await.is_err());
        assert!(current.check().await.is_err());

        // Losing the capture record still fences every generation and service.
        let capture = registration.checks[0].key.clone();
        erase(&mut a, capture).await;
        assert!(registration.check().await.is_err());
        assert!(*failure_a.borrow());
        assert!(newest.check().await.is_err());
        b.close().await;
        a.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn leases_survive_a_data_runtime_stall_and_still_fence_changed_keys_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("lease-io-test-{}", uuid::Uuid::new_v4());
        let (failed, failure) = watch::channel(false);
        let mut presence = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
            .await
            .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let registration = presence.registration();
        let root = presence.authority().unwrap();
        let mut admission = root.admission("data-stall", true).await.unwrap().unwrap();
        // This current-thread data runtime cannot poll transport or timers.
        // The real PD lease must stay alive beyond its unchanged ten-second TTL.
        std::thread::sleep(Duration::from_secs(TTL as u64 + 2));
        assert!(!*failure.borrow());
        registration.check().await.unwrap();
        root.check().await.unwrap();
        admission.authority.check().await.unwrap();
        let key = admission.authority.checks.last().unwrap().key.clone();
        presence
            .client
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key,
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(admission.authority.check().await.is_err());
        root.check().await.unwrap();
        admission.close().await;
        let capture = registration.checks[0].key.clone();
        presence
            .client
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: capture,
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(registration.check().await.is_err());
        assert!(root.check().await.is_err());
        presence.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn resignation_preserves_capture_and_fences_old_coordinator_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("resign-test-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = watch::channel(false);
        let (failed_b, failure_b) = watch::channel(false);
        let mut a = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let capture = registration.checks[0].key.clone();
        let before = a
            .client
            .range(RangeRequest {
                key: capture.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before.len(), 1);
        let old = a.authority().unwrap();
        // Batched routing reads retain exactly the sequential point-read
        // preconditions, including absent hints. Post-read edits fence only
        // that child operation, leaving the live parent usable.
        let one = old
            .assign("batch-one", b"one".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let two = old
            .assign("batch-two", b"two".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let bindings = vec![
            ("batch-one".into(), one.epoch),
            ("batch-two".into(), two.epoch),
            ("batch-absent".into(), 0),
        ];
        let bound = old.bind_assignments(&bindings).await.unwrap();
        let revision_bound = old.bind_assignment_revisions(&bindings).await.unwrap();
        assert_eq!(
            revision_bound.checks.len(),
            old.checks.len() + bindings.len()
        );
        revision_bound.check().await.unwrap();
        assert_eq!(
            old.assignments(
                &bindings
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect::<Vec<_>>()
            )
            .await
            .unwrap(),
            vec![
                Some((b"one".to_vec(), one.epoch)),
                Some((b"two".to_vec(), two.epoch)),
                None
            ]
        );
        let mut sequential = old.clone();
        for (key, revision) in &bindings {
            sequential = sequential.bind_assignment(key, *revision).await.unwrap();
        }
        assert_eq!(bound.checks, sequential.checks);
        bound.check().await.unwrap();
        old.assign("batch-two", b"changed".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(bound.check().await.is_err());
        assert!(revision_bound.check().await.is_err());
        assert!(old
            .bind_assignment_revisions(&bindings)
            .await
            .err()
            .unwrap()
            .is::<AssignmentChanged>());
        assert!(sequential.check().await.is_err());
        assert!(old.bind_assignments(&bindings).await.is_err());
        old.check().await.unwrap();
        let absent = old
            .bind_assignments(&[("batch-absent".into(), 0)])
            .await
            .unwrap();
        let revision_absent = old
            .bind_assignment_revisions(&[("batch-absent".into(), 0)])
            .await
            .unwrap();
        old.assign("batch-absent", b"move".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(absent.check().await.is_err());
        assert!(revision_absent.check().await.is_err());
        old.check().await.unwrap();
        let catalog_keys = (1..=64)
            .map(|id| format!("catalog/placement/{id}"))
            .collect::<Vec<_>>();
        let published = a
            .client
            .txn(TxnRequest {
                success: catalog_keys
                    .iter()
                    .map(|key| put(&old.assignment_key(key), b"target", 0))
                    .collect(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let revision = published.header.unwrap().revision as u64;
        assert!(published.succeeded);
        let catalog_bindings = catalog_keys
            .iter()
            .map(|key| (key.clone(), revision))
            .collect::<Vec<_>>();
        let catalog_bound = old
            .bind_assignment_revisions(&catalog_bindings)
            .await
            .unwrap();
        catalog_bound.check().await.unwrap();
        old.assign(&catalog_keys[63], b"moved".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(catalog_bound.check().await.is_err());
        old.check().await.unwrap();
        // Cohorts share admission but preserve role and hint isolation. A
        // single etcd write gives both new roles the same revision.
        let layout = old
            .assign("cohort-layout", b"layout".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let groups = vec![
            (
                old.clone(),
                vec![
                    ("cohort-layout".into(), layout.epoch),
                    ("cohort-hint-a".into(), 0),
                ],
            ),
            (
                old.clone(),
                vec![
                    ("cohort-layout".into(), layout.epoch),
                    ("cohort-hint-b".into(), 0),
                ],
            ),
        ];
        let bound = Authority::bind_assignment_groups(&groups).await.unwrap();
        let members = vec![
            (bound[0].clone(), "cohort-role-a".into(), b"a".to_vec()),
            (bound[1].clone(), "cohort-role-b".into(), b"b".to_vec()),
        ];
        let assigned = Authority::assign_many(&members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(assigned[0].epoch, assigned[1].epoch);
        let receiver = b.registration();
        let roles = vec![
            (
                "cohort-role-a".into(),
                assigned[0].epoch,
                a.capture_id.clone(),
                old.coordinator_epoch,
            ),
            (
                "cohort-role-b".into(),
                assigned[1].epoch,
                a.capture_id.clone(),
                old.coordinator_epoch,
            ),
        ];
        let accepted = receiver.assigned_many(&roles).await.unwrap();
        let accepted = Authority::bind_assignment_groups(
            &accepted
                .into_iter()
                .zip(groups.iter().map(|(_, bindings)| bindings.clone()))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        for child in &accepted {
            child.check().await.unwrap();
        }
        let reused = Authority::assign_many(&members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(
            reused.iter().map(|c| c.epoch).collect::<Vec<_>>(),
            assigned.iter().map(|c| c.epoch).collect::<Vec<_>>()
        );
        let mut changed = members.clone();
        changed[1].2 = b"b-new".to_vec();
        let current = Authority::assign_many(&changed, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(current[0].epoch, assigned[0].epoch);
        assert!(current[1].epoch > assigned[1].epoch);
        accepted[0].check().await.unwrap();
        assert!(accepted[1].check().await.is_err());
        assert!(receiver.assigned_many(&roles).await.is_err());
        receiver.check().await.unwrap();
        old.assign("cohort-hint-a", b"move".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(current[0].check().await.is_err());
        current[1].check().await.unwrap();
        assert!(accepted[0].check().await.is_err());
        old.check().await.unwrap();
        // Exercise the complete real-etcd admission path at the progress bound,
        // including existing hint values as well as role revisions and values.
        let mut wide_hints = Vec::new();
        for n in 0..MAX_AUTHORITY_COHORT {
            let name = format!("cohort-wide-hint-{n}");
            let saved = old
                .assign(&name, b"stable".to_vec(), &a.capture_id)
                .await
                .unwrap();
            wide_hints.push((name, saved.epoch));
        }
        let wide_groups = wide_hints
            .iter()
            .map(|hint| {
                (
                    old.clone(),
                    vec![("cohort-layout".into(), layout.epoch), hint.clone()],
                )
            })
            .collect::<Vec<_>>();
        let wide_bound = Authority::bind_assignment_groups(&wide_groups)
            .await
            .unwrap();
        let wide_members = wide_bound
            .into_iter()
            .enumerate()
            .map(|(n, parent)| {
                (
                    parent,
                    format!("cohort-wide-role-{n}"),
                    n.to_string().into_bytes(),
                )
            })
            .collect::<Vec<_>>();
        let wide_assigned = Authority::assign_many(&wide_members, &b.capture_id)
            .await
            .unwrap();
        let wide_roles = wide_assigned
            .iter()
            .enumerate()
            .map(|(n, child)| {
                (
                    format!("cohort-wide-role-{n}"),
                    child.epoch,
                    a.capture_id.clone(),
                    old.coordinator_epoch,
                )
            })
            .collect::<Vec<_>>();
        let wide_accepted = receiver.assigned_many(&wide_roles).await.unwrap();
        let wide_accepted = Authority::bind_assignment_groups(
            &wide_accepted
                .into_iter()
                .zip(wide_groups.iter().map(|(_, bindings)| bindings.clone()))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        let wide_joined = Authority::intersect(&wide_accepted).await.unwrap();
        assert!(wide_joined.checks.len() <= 120);
        wide_joined.check().await.unwrap();
        let reused_wide = Authority::assign_many(&wide_members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(
            reused_wide.iter().map(|c| c.epoch).collect::<Vec<_>>(),
            wide_assigned.iter().map(|c| c.epoch).collect::<Vec<_>>()
        );
        let mut overflow = wide_groups.clone();
        overflow.push(wide_groups[0].clone());
        assert!(Authority::bind_assignment_groups(&overflow).await.is_err());
        old.assign(
            &wide_hints.last().unwrap().0,
            b"moved".to_vec(),
            &a.capture_id,
        )
        .await
        .unwrap();
        assert!(wide_joined.check().await.is_err());
        assert!(wide_accepted.last().unwrap().check().await.is_err());
        for child in &wide_accepted[..wide_accepted.len() - 1] {
            child.check().await.unwrap();
        }
        old.check().await.unwrap();
        println!(
            "NATIVE_PROGRESS_COHORT_COMPLETE members={} compares={}",
            MAX_AUTHORITY_COHORT,
            wide_joined.checks.len()
        );
        let mut store = old.checkpoint_store("resignation-witness");
        assert!(store.load().await.unwrap().is_none());
        store.commit(b"before".to_vec()).await.unwrap();
        let info_key =
            format!("/tidb/cdc/{cluster}/default/changefeed/info/cas-witness").into_bytes();
        let absent = store.read_record(info_key.clone()).await.unwrap();
        assert!(absent.value.is_none());
        store
            .commit_records(b"before".to_vec(), vec![(absent, Some(b"target".to_vec()))])
            .await
            .unwrap();
        let record = store.read_record(info_key.clone()).await.unwrap();
        assert_eq!(record.value.as_deref(), Some(b"target".as_slice()));
        assert_eq!(record.revision, store.revision() as i64);
        // An external edit races a transaction whose manifest revision is
        // still current. Neither part of that stale transaction may commit.
        a.client
            .txn(TxnRequest {
                compare: vec![],
                success: vec![put(&info_key, b"external", 0)],
                failure: vec![],
            })
            .await
            .unwrap();
        assert!(store
            .commit_records(
                b"must-not-commit".to_vec(),
                vec![(record, Some(b"must-not-overwrite".to_vec()))]
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        let external = store.read_record(info_key.clone()).await.unwrap();
        assert_eq!(external.value.as_deref(), Some(b"external".as_slice()));
        store
            .commit_records(
                b"before".to_vec(),
                vec![(external, Some(b"target".to_vec()))],
            )
            .await
            .unwrap();
        let info_prefix = format!("/tidb/cdc/{cluster}/default/changefeed/info/").into_bytes();
        let records = store.read_prefix(info_prefix, false).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, info_key);
        assert_eq!(records[0].value.as_deref(), Some(b"target".as_slice()));
        let captures_prefix = format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/").into_bytes();
        assert_eq!(
            store
                .read_prefix(captures_prefix.clone(), true)
                .await
                .unwrap()
                .len(),
            2
        );
        assert!(store.read_prefix(captures_prefix, false).await.is_err());
        let status_key =
            format!("/tidb/cdc/{cluster}/default/changefeed/status/cas-witness").into_bytes();
        a.client
            .txn(TxnRequest {
                success: vec![put(&status_key, b"checkpoint-100", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        let saved_status = store.read_record(status_key.clone()).await.unwrap();
        // A checkpoint race must reject both the new manifest and native info,
        // even though ownership and the prior manifest revision still match.
        a.client
            .txn(TxnRequest {
                success: vec![put(&status_key, b"checkpoint-101", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        let saved_info = store.read_record(info_key.clone()).await.unwrap();
        assert!(store
            .commit_records(
                b"wrong-baseline".to_vec(),
                vec![
                    (saved_info, Some(b"must-not-overwrite".to_vec())),
                    (saved_status.clone(), saved_status.value.clone()),
                ]
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        assert_eq!(
            store
                .read_record(info_key.clone())
                .await
                .unwrap()
                .value
                .as_deref(),
            Some(b"target".as_slice())
        );
        let fresh_status = store.read_record(status_key.clone()).await.unwrap();
        store
            .commit_records(
                b"before".to_vec(),
                vec![(fresh_status.clone(), fresh_status.value.clone())],
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .read_record(status_key)
                .await
                .unwrap()
                .value
                .as_deref(),
            Some(b"checkpoint-101".as_slice())
        );
        a.resign().await.unwrap();
        registration.check().await.unwrap();
        assert!(old.check().await.is_err());
        assert!(store.commit(b"stale".to_vec()).await.is_err());
        assert!(store.read_record(info_key.clone()).await.is_err());
        assert!(store
            .read_prefix(
                format!("/tidb/cdc/{cluster}/default/changefeed/info/").into_bytes(),
                false
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        assert!(b.try_lead().await.unwrap());
        let b_epoch = b.authority().unwrap().coordinator_epoch;
        assert!(!a.try_lead().await.unwrap());
        assert!(a.owner_epoch.unwrap() > b_epoch);
        let after = a
            .client
            .range(RangeRequest {
                key: capture.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before, after);
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.coordinator_epoch > old.coordinator_epoch);
        let mut successor = current.checkpoint_store("resignation-witness");
        assert_eq!(successor.load().await.unwrap().unwrap(), b"before");
        successor.commit(b"after".to_vec()).await.unwrap();
        assert!(store.commit(b"stale-again".to_vec()).await.is_err());
        assert_eq!(successor.load().await.unwrap().unwrap(), b"after");
        // Cross a heartbeat boundary with both captures and registration intact.
        tokio::time::sleep(Duration::from_secs(4)).await;
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        let final_capture = a
            .client
            .range(RangeRequest {
                key: capture,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before, final_capture);
        let final_info = successor.read_record(info_key.clone()).await.unwrap();
        assert_eq!(final_info.value.as_deref(), Some(b"target".as_slice()));
        successor
            .commit_records(b"after".to_vec(), vec![(final_info, None)])
            .await
            .unwrap();
        assert!(successor
            .read_record(info_key)
            .await
            .unwrap()
            .value
            .is_none());
        successor.clear().await.unwrap();
        a.close().await;
        b.close().await;
    }
}

#[cfg(test)]
mod assignment_tests {
    use super::*;
    use crate::etcdserverpb::{
        kv_server::{Kv, KvServer},
        RangeResponse, TxnResponse,
    };
    use crate::mvccpb::KeyValue;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    };
    #[test]
    fn ownership_revision_changes_do_not_mask_missing_or_foreign_cluster_headers() {
        assert!(current_ownership(header(), false, 7)
            .unwrap_err()
            .is::<OwnershipChanged>());
        assert!(current_ownership(header(), true, 7).is_ok());
        assert!(!current_ownership(header(), false, 8)
            .unwrap_err()
            .is::<OwnershipChanged>());
        assert!(!current_ownership(None, false, 7)
            .unwrap_err()
            .is::<OwnershipChanged>());
    }
    #[test]
    fn routing_revision_changes_are_distinct_from_invalid_assignment_snapshots() {
        use crate::etcdserverpb::{response_op::Response, ResponseOp};
        let key = b"routing".to_vec();
        let response = |record| ResponseOp {
            response: Some(Response::ResponseRange(RangeResponse {
                header: header(),
                kvs: vec![record],
            })),
        };
        let record = KeyValue {
            key: key.clone(),
            mod_revision: 11,
            value: b"current".to_vec(),
            ..Default::default()
        };
        let changed =
            assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(record.clone())])
                .unwrap_err();
        assert!(changed.is::<AssignmentChanged>());
        for bad in [
            KeyValue {
                key: b"foreign".to_vec(),
                ..record.clone()
            },
            KeyValue {
                lease: 9,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 0,
                ..record
            },
        ] {
            let error =
                assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(bad)]).unwrap_err();
            assert!(!error.is::<AssignmentChanged>());
        }
    }
    #[derive(Clone)]
    struct State {
        mode: u8,
        entered: Arc<tokio::sync::Notify>,
        invalid: Arc<AtomicBool>,
        commits: Arc<Mutex<Vec<TxnRequest>>>,
    }
    fn header() -> Option<ResponseHeader> {
        Some(ResponseHeader {
            cluster_id: 7,
            revision: 50,
            ..Default::default()
        })
    }
    #[tonic::async_trait]
    impl Kv for State {
        async fn range(
            &self,
            request: tonic::Request<RangeRequest>,
        ) -> std::result::Result<tonic::Response<RangeResponse>, tonic::Status> {
            let key = request.into_inner().key;
            if self.mode == 15 {
                return std::future::pending().await;
            }
            let kvs = if key.ends_with(b"/capture/worker") {
                vec![KeyValue {
                    key,
                    create_revision: 9,
                    mod_revision: 9,
                    lease: 4,
                    value: b"registered-worker".to_vec(),
                    ..Default::default()
                }]
            } else if self.mode == 14 && key.starts_with(b"/tidb/ticdc-rs/test/maintainers/") {
                vec![KeyValue {
                    key,
                    mod_revision: 50,
                    value: b"existing-work".to_vec(),
                    ..Default::default()
                }]
            } else if self.mode == 3
                && key
                    .windows(b"/admissions/".len())
                    .any(|w| w == b"/admissions/")
            {
                vec![KeyValue {
                    key,
                    lease: 9,
                    ..Default::default()
                }]
            } else {
                vec![]
            };
            Ok(tonic::Response::new(RangeResponse {
                header: header(),
                kvs,
            }))
        }
        async fn txn(
            &self,
            request: tonic::Request<TxnRequest>,
        ) -> std::result::Result<tonic::Response<TxnResponse>, tonic::Status> {
            let request = request.into_inner();
            if matches!(self.mode, 12..=14 | 16..=18) {
                let first = {
                    let mut requests = self.commits.lock().unwrap();
                    requests.push(request.clone());
                    requests.len() == 1
                };
                if self.mode == 16 && first {
                    return Err(tonic::Status::unavailable("retry registration read"));
                }
                if self.mode == 17 && first || self.mode == 18 {
                    return std::future::pending().await;
                }
                if request
                    .success
                    .iter()
                    .any(|op| matches!(op.request, Some(Request::RequestPut(_))))
                {
                    self.entered.notify_one();
                    if self.mode == 12 {
                        std::future::pending::<()>().await;
                    }
                    return Ok(tonic::Response::new(TxnResponse {
                        header: header(),
                        succeeded: false,
                        responses: vec![],
                    }));
                }
                let responses = request
                    .success
                    .iter()
                    .map(|op| {
                        let Some(Request::RequestRange(range)) = &op.request else {
                            panic!("unexpected cohort request")
                        };
                        let kvs = if range.key.ends_with(b"/capture/worker") {
                            vec![KeyValue {
                                key: range.key.clone(),
                                create_revision: 9,
                                mod_revision: 9,
                                lease: 4,
                                value: b"registered-worker".to_vec(),
                                ..Default::default()
                            }]
                        } else {
                            vec![]
                        };
                        crate::etcdserverpb::ResponseOp {
                            response: Some(
                                crate::etcdserverpb::response_op::Response::ResponseRange(
                                    RangeResponse {
                                        header: header(),
                                        kvs,
                                    },
                                ),
                            ),
                        }
                    })
                    .collect();
                return Ok(tonic::Response::new(TxnResponse {
                    header: header(),
                    succeeded: true,
                    responses,
                }));
            }
            if self.mode >= 4 && !request.success.is_empty() {
                self.commits.lock().unwrap().push(request.clone());
                let responses = request
                    .success
                    .iter()
                    .map(|op| {
                        let Some(Request::RequestRange(range)) = &op.request else {
                            panic!("assignment acceptance must be read only");
                        };
                        let owner = !range.range_end.is_empty();
                        let mut key = range.key.clone();
                        if owner {
                            assert_eq!(
                                (range.sort_order, range.sort_target, range.limit),
                                (1, 2, 1)
                            );
                            key.extend_from_slice(b"/elected");
                        }
                        crate::etcdserverpb::ResponseOp {
                            response: Some(
                                crate::etcdserverpb::response_op::Response::ResponseRange(
                                    RangeResponse {
                                        header: header(),
                                        kvs: vec![KeyValue {
                                            key,
                                            create_revision: if owner { 3 } else { 50 },
                                            mod_revision: if self.mode == 7 && !owner {
                                                49
                                            } else {
                                                50
                                            },
                                            lease: if owner || self.mode == 6 { 4 } else { 0 },
                                            value: if range.keys_only {
                                                Vec::new()
                                            } else if owner {
                                                if self.mode == 5 {
                                                    b"other".to_vec()
                                                } else {
                                                    b"coordinator".to_vec()
                                                }
                                            } else {
                                                b"work".to_vec()
                                            },
                                            ..Default::default()
                                        }],
                                    },
                                ),
                            ),
                        }
                    })
                    .collect();
                if self.mode == 8 {
                    self.invalid.store(true, Ordering::SeqCst);
                }
                let mut header = header();
                if self.mode == 9 {
                    header.as_mut().unwrap().cluster_id = 8;
                }
                return Ok(tonic::Response::new(TxnResponse {
                    header,
                    succeeded: self.mode != 10,
                    responses,
                }));
            }
            if !request.success.is_empty() {
                self.commits.lock().unwrap().push(request);
                self.entered.notify_one();
                if self.mode == 0 {
                    std::future::pending::<()>().await;
                }
                return Ok(tonic::Response::new(TxnResponse {
                    header: header(),
                    succeeded: self.mode == 2,
                    responses: vec![],
                }));
            }
            Ok(tonic::Response::new(TxnResponse {
                header: header(),
                succeeded: request.compare.is_empty()
                    || !self.invalid.load(Ordering::SeqCst)
                    || (self.mode == 11
                        && request.compare.iter().all(|check| {
                            !check.key.starts_with(b"/tidb/ticdc-rs/test/maintainers/")
                        })),
                responses: vec![],
            }))
        }
    }
    struct Fixture {
        authority: Authority,
        state: State,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture(mode: u8) -> Fixture {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = State {
            mode,
            entered: Arc::default(),
            invalid: Arc::default(),
            commits: Arc::default(),
        };
        let (send, receive) = mpsc::channel(8);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if send.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        let service = state.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receive))
                .await
                .unwrap();
        });
        let authority = Authority {
            tls: Default::default(),
            client: KvClient::connect(format!("http://{address}"))
                .await
                .unwrap(),
            lease_client: LeaseClient::connect(format!("http://{address}"))
                .await
                .unwrap(),
            checks: vec![],
            etcd_cluster: 7,
            epoch: 3,
            coordinator_epoch: 3,
            capture_id: "coordinator".into(),
            local_capture_id: "coordinator".into(),
            cdc_cluster: "test".into(),
            failed: watch::channel(false).0,
            ancestors: Vec::new(),
            dml_proof: None,
        };
        Fixture {
            authority,
            state,
            tasks: vec![accept, server],
        }
    }
    #[tokio::test]
    async fn checkpoint_batch_fences_every_revision_and_advances_only_on_success() {
        for mode in [1, 2] {
            let f = fixture(mode).await;
            let mut manifest = f.authority.checkpoint_store("manifest");
            manifest.revision = 10;
            let mut a = f.authority.checkpoint_store("a");
            a.revision = 11;
            let mut b = f.authority.checkpoint_store("b");
            b.revision = 12;
            let result = ManifestStore::commit_progress(
                vec![(&mut a, vec![1]), (&mut b, vec![2])],
                Some(&manifest),
            )
            .await;
            assert_eq!(result.is_ok(), mode == 2);
            assert_eq!(
                (a.revision, b.revision),
                if mode == 2 { (50, 50) } else { (11, 12) }
            );
            let commits = f.state.commits.lock().unwrap();
            assert_eq!(commits.len(), 1);
            assert_eq!(commits[0].success.len(), 2);
            assert_eq!(commits[0].compare.len(), 3);
            for (key, rev) in [(&manifest.key, 10), (&a.key, 11), (&b.key, 12)] {
                assert!(commits[0].compare.contains(&compare(
                    key,
                    2,
                    TargetUnion::ModRevision(rev)
                )));
            }
        }
    }

    pub(crate) async fn test_coordinator_assignment(
    ) -> (Authority, Authority, impl FnOnce(), impl Drop) {
        let mut fixture = fixture(2).await;
        fixture.authority.capture_id = "worker".into();
        let coordinator = fixture.authority.clone();
        let mut assignment = coordinator.child();
        assignment
            .checks
            .push(compare(b"old-guard", 2, TargetUnion::ModRevision(10)));
        let invalid = fixture.state.invalid.clone();
        invalid.store(true, Ordering::SeqCst);
        (
            coordinator,
            assignment,
            move || invalid.store(false, Ordering::SeqCst),
            fixture,
        )
    }
    #[tokio::test]
    async fn producer_registration_retries_while_the_data_worker_is_busy() {
        let mut fixture = lease_io::handle()
            .unwrap()
            .spawn(fixture(16))
            .await
            .unwrap();
        fixture
            .authority
            .checks
            .push(compare(b"capture", 2, TargetUnion::ModRevision(10)));
        let mut check = std::pin::pin!(fixture.authority.registered_drain_target(7));
        assert!(futures_util::poll!(&mut check).is_pending());
        // The caller cannot drive the retry while processing a large batch.
        let until = Instant::now() + RPC;
        while fixture.state.commits.lock().unwrap().len() < 2 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(fixture.state.commits.lock().unwrap().len(), 2);
        let snapshot = check.await.unwrap();
        assert_eq!(snapshot.source, 7);
        assert_eq!(snapshot.revision, 0);
        assert!(!fixture.authority.is_fenced());
        let requests = fixture.state.commits.lock().unwrap();
        assert_eq!(requests[0], requests[1]);
        assert_eq!(requests[0].compare, fixture.authority.checks);
        assert!(requests[0].failure.is_empty());
        assert!(matches!(&requests[0].success[..], [RequestOp {
            request: Some(Request::RequestRange(range))
        }] if range.key == fixture.authority.assignment_key("source:7:capture-drain-target")));
    }

    #[tokio::test]
    async fn registered_drain_read_retries_one_timeout_and_bounds_a_persistent_stall() {
        let transient = fixture(17).await;
        let stalled = fixture(18).await;
        let (recovered, expired) = tokio::join!(
            transient.authority.registered_drain_target(7),
            stalled.authority.registered_drain_target(7)
        );
        assert!(recovered.is_ok());
        assert!(expired.unwrap_err().is::<tokio::time::error::Elapsed>());
        assert!(!transient.authority.is_fenced());
        assert!(stalled.authority.is_fenced());
        for f in [transient, stalled] {
            assert_eq!(f.state.commits.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn registered_drain_read_fences_a_foreign_cluster_or_lost_registration_without_retry() {
        for mode in [9, 10] {
            let f = fixture(mode).await;
            assert!(f.authority.registered_drain_target(7).await.is_err());
            assert!(f.authority.is_fenced());
            assert!(f.authority.registered_drain_target(7).await.is_err());
            assert_eq!(f.state.commits.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn assignment_point_read_progresses_while_the_data_worker_is_busy() {
        // Match production by opening the channel on the lease runtime.
        let fixture = lease_io::handle()
            .unwrap()
            .spawn(fixture(14))
            .await
            .unwrap();
        let key = fixture.authority.assignment_key("feed");
        let read = fixture.authority.read_assignment(key.clone()).unwrap();
        let until = Instant::now() + RPC;
        // Deliberately never yield this current-thread runtime to the RPC.
        while !read.is_finished() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(read.is_finished());
        let response = read.await.unwrap().unwrap();
        assert_eq!(response.kvs.len(), 1);
        assert_eq!(response.kvs[0].key, key);
        assert_eq!(response.kvs[0].mod_revision, 50);
        assert_eq!(response.kvs[0].value, b"existing-work");
    }

    #[tokio::test]
    async fn a_stalled_assignment_read_still_observes_the_rpc_deadline() {
        let fixture = fixture(15).await;
        let error = tokio::time::timeout(RPC * 2, fixture.authority.assignment("feed"))
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(fixture.state.commits.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn monitored_dml_reuses_only_its_own_live_assignment() {
        let fixture = fixture(12).await;
        let requests = || fixture.state.commits.lock().unwrap().len();
        let parent = fixture.authority.clone();
        let assignment = parent.child().monitor_dml();
        assignment.check().await.unwrap();
        for _ in 0..32 {
            assignment.clone().check_dml().await.unwrap();
        }
        assert_eq!(requests(), 1);
        // A new binding cannot borrow its parent's positive result.
        assignment.child().check_dml().await.unwrap();
        assert_eq!(requests(), 2);
        assignment
            .dml_proof
            .as_ref()
            .unwrap()
            .publish(Instant::now());
        assignment.check_dml().await.unwrap();
        assert_eq!(requests(), 3);
        // Explicit checks, e.g. DDL and the dispatcher monitor, always read etcd.
        assignment.check().await.unwrap();
        assert_eq!(requests(), 4);
        parent.fail();
        assert!(assignment.check_dml().await.is_err());
        assert_eq!(requests(), 4);
    }

    #[tokio::test]
    async fn failed_assignment_monitor_invalidates_all_dml_lanes() {
        let fixture = fixture(2).await;
        let mut assignment = fixture.authority.child().monitor_dml();
        assignment
            .checks
            .push(compare(b"guard", 2, TargetUnion::ModRevision(10)));
        let lane = assignment.clone();
        assignment.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(assignment.check().await.is_err());
        assert!(lane.check_dml().await.is_err());
        assert!(!fixture.authority.is_fenced());
    }

    #[tokio::test]
    async fn coordinator_placement_snapshot_uses_one_fenced_read() {
        let mut fixture = fixture(4).await;
        let authority = &mut fixture.authority;
        authority
            .checks
            .push(compare(b"local-owner", 1, TargetUnion::CreateRevision(3)));
        let feeds = ["layout".into(), "topology".into()];
        let revisions = authority
            .coordinator_assignments("coordinator", 3, &feeds, true)
            .await
            .unwrap();
        assert_eq!(revisions, vec![Some((vec![], 50)); 2]);
        {
            let transactions = fixture.state.commits.lock().unwrap();
            let [txn] = transactions.as_slice() else {
                panic!("expected one guarded snapshot");
            };
            assert_eq!(txn.compare, authority.checks);
            assert!(txn.failure.is_empty());
            assert_eq!(txn.success.len(), 3);
            for (index, op) in txn.success.iter().enumerate() {
                let Some(Request::RequestRange(range)) = &op.request else {
                    panic!("expected only range reads");
                };
                assert_eq!(range.keys_only, index != 0);
            }
        }
        let records = authority
            .coordinator_assignments("coordinator", 3, &feeds, false)
            .await
            .unwrap();
        assert_eq!(records, vec![Some((b"work".to_vec(), 50)); 2]);
    }

    #[tokio::test]
    async fn coordinator_placement_snapshot_fences_only_a_failed_local_compare() {
        for (mode, fenced) in [(5, false), (6, false), (10, true)] {
            let fixture = fixture(mode).await;
            assert!(fixture
                .authority
                .coordinator_assignments("coordinator", 3, &["layout".into()], true)
                .await
                .is_err());
            assert_eq!(*fixture.authority.failed.borrow(), fenced);
        }
    }

    #[tokio::test]
    async fn cohort_bindings_coread_common_keys_and_keep_sibling_failure_independent() {
        let fixture = fixture(11).await;
        let groups = vec![
            (
                fixture.authority.clone(),
                vec![("layout".into(), 50), ("hint-a".into(), 50)],
            ),
            (
                fixture.authority.clone(),
                vec![("layout".into(), 50), ("hint-b".into(), 50)],
            ),
        ];
        let children = Authority::bind_assignment_groups(&groups).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), 3);
        }
        assert!(children[0]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-a")));
        assert!(!children[0]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-b")));
        assert!(children[1]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-b")));
        children[0].fail();
        assert!(children[0].check().await.is_err());
        children[1].check().await.unwrap();
        fixture.authority.check().await.unwrap();
        let mut conflicting = groups.clone();
        conflicting[1].1[0].1 += 1;
        assert!(Authority::bind_assignment_groups(&conflicting)
            .await
            .is_err());
        let mut stale = groups.clone();
        for (_, bindings) in &mut stale {
            bindings[0].1 = 49;
        }
        let error = Authority::bind_assignment_groups(&stale)
            .await
            .err()
            .unwrap();
        assert!(error.is::<AssignmentChanged>());
        fixture.authority.check().await.unwrap();
        assert!(Authority::bind_assignment_groups(&[]).await.is_err());
    }

    #[tokio::test]
    async fn cohort_acceptance_checks_shared_owner_and_retains_only_each_own_role() {
        let fixture = fixture(4).await;
        let roles = vec![
            ("role-a".into(), 50, "coordinator".into(), 3),
            ("role-b".into(), 50, "coordinator".into(), 3),
        ];
        let children = fixture.authority.assigned_many(&roles).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), 3);
        }
        for (i, child) in children.iter().enumerate() {
            assert!(child
                .checks
                .iter()
                .any(|c| c.key == fixture.authority.assignment_key(&roles[i].0)));
            assert!(!child
                .checks
                .iter()
                .any(|c| c.key == fixture.authority.assignment_key(&roles[1 - i].0)));
        }
        children[0].fail();
        children[1].check().await.unwrap();
        fixture.authority.check().await.unwrap();
        assert!(fixture
            .authority
            .assigned_many(&[roles[0].clone(), roles[0].clone()])
            .await
            .is_err());
        for mode in [5, 6, 7, 8, 9, 10] {
            let fixture = self::fixture(mode).await;
            assert!(
                fixture.authority.assigned_many(&roles).await.is_err(),
                "mode {mode}"
            );
        }
    }

    #[tokio::test]
    async fn uncertain_cohort_commit_fences_all_submitters_but_known_rejection_does_not() {
        let fixture = fixture(12).await;
        let members = vec![
            (fixture.authority.child(), "a".into(), b"one".to_vec()),
            (fixture.authority.child(), "b".into(), b"two".to_vec()),
        ];
        let submitted = members.clone();
        let task = tokio::spawn(async move { Authority::assign_many(&submitted, "worker").await });
        tokio::time::timeout(RPC, fixture.state.entered.notified())
            .await
            .unwrap();
        task.abort();
        assert!(task.await.err().unwrap().is_cancelled());
        assert!(members.iter().all(|(a, _, _)| *a.failed.borrow()));
        fixture.authority.check().await.unwrap();
        let fixture = self::fixture(13).await;
        let members = vec![
            (fixture.authority.child(), "a".into(), b"one".to_vec()),
            (fixture.authority.child(), "b".into(), b"two".to_vec()),
        ];
        let error = Authority::assign_many(&members, "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>());
        assert!(members.iter().all(|(a, _, _)| !*a.failed.borrow()));
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn routing_snapshot_uses_one_read_and_preserves_each_revision_value_and_absence() {
        use crate::etcdserverpb::{response_op::Response, ResponseOp};
        let mut fixture = fixture(11).await;
        let registration = compare(b"registration", 4, TargetUnion::Lease(12));
        fixture.authority.checks.push(registration.clone());
        let bindings = vec![("layout".into(), 50), ("catalog".into(), 50)];
        let bound = fixture.authority.bind_assignments(&bindings).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), bindings.len());
            assert!(requests[0]
                .success
                .iter()
                .all(|op| matches!(op.request, Some(Request::RequestRange(_)))));
        }
        assert_eq!(
            fixture
                .authority
                .assignments(
                    &bindings
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect::<Vec<_>>()
                )
                .await
                .unwrap(),
            vec![Some((b"work".to_vec(), 50)), Some((b"work".to_vec(), 50))]
        );
        assert!(fixture.authority.assignments(&[]).await.is_err());
        assert!(fixture
            .authority
            .assignments(&(0..129).map(|n| n.to_string()).collect::<Vec<_>>())
            .await
            .is_err());
        assert!(bound.checks.contains(&registration));
        for (feed, revision) in &bindings {
            let key = fixture.authority.assignment_key(feed);
            assert!(bound.checks.contains(&compare(
                &key,
                2,
                TargetUnion::ModRevision(*revision as i64)
            )));
            assert!(bound
                .checks
                .contains(&compare(&key, 3, TargetUnion::Value(b"work".to_vec()))));
        }
        bound.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(bound.check().await.is_err());
        fixture.authority.check().await.unwrap();

        let key = b"present".to_vec();
        let missing = b"missing".to_vec();
        let record = KeyValue {
            key: key.clone(),
            value: b"value".to_vec(),
            mod_revision: 10,
            ..Default::default()
        };
        let response = |records| ResponseOp {
            response: Some(Response::ResponseRange(RangeResponse {
                header: header(),
                kvs: records,
            })),
        };
        let keys = [(key.clone(), 10), (missing.clone(), 0)];
        let checks = assignment_snapshot_checks(
            &keys,
            vec![response(vec![record.clone()]), response(vec![])],
        )
        .unwrap();
        assert_eq!(
            checks,
            vec![
                compare(&key, 2, TargetUnion::ModRevision(10)),
                compare(&key, 3, TargetUnion::Value(b"value".to_vec())),
                compare(&missing, 2, TargetUnion::ModRevision(0))
            ]
        );
        assert!(assignment_snapshot_checks(&keys, vec![response(vec![record.clone()])]).is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10)],
            vec![ResponseOp { response: None }]
        )
        .is_err());
        for bad in [
            KeyValue {
                key: missing.clone(),
                ..record.clone()
            },
            KeyValue {
                lease: 9,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 0,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 11,
                ..record.clone()
            },
        ] {
            assert!(
                assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(vec![bad])])
                    .is_err()
            );
        }
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 0)],
            vec![response(vec![record.clone()])]
        )
        .is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10)],
            vec![response(vec![record.clone(), record.clone()])]
        )
        .is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10), (key.clone(), 10)],
            vec![response(vec![record.clone()]), response(vec![record])]
        )
        .is_err());
        assert!(
            assignment_snapshot_checks(&[(missing, u64::MAX)], vec![response(vec![])]).is_err()
        );
    }
    #[tokio::test]
    async fn catalog_revision_cohort_fences_mixed_hints_without_exhausting_etcd_compares() {
        let mut fixture = fixture(11).await;
        let barrier = compare(b"routing-barrier", 2, TargetUnion::ModRevision(9));
        fixture.authority.checks.push(barrier.clone());
        let bindings = (1..=64)
            .map(|table| {
                (
                    format!("feed/placement/{table}"),
                    if table % 2 == 0 { table } else { 0 },
                )
            })
            .collect::<Vec<_>>();
        let child = fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .unwrap();
        assert_eq!(child.checks.len(), 65);
        assert!(child.checks.contains(&barrier));
        for (key, revision) in &bindings {
            assert!(child.checks.contains(&compare(
                &fixture.authority.assignment_key(key),
                2,
                TargetUnion::ModRevision(*revision as i64)
            )));
        }
        child.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .err()
            .unwrap()
            .is::<AssignmentChanged>());
        fixture.authority.check().await.unwrap();
        assert!(!*fixture.authority.failed.borrow());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&[])
            .await
            .is_err());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&[("hint".into(), u64::MAX)])
            .await
            .is_err());
        fixture.authority.checks.extend((0..56).map(|n| {
            compare(
                format!("ancestor{n}").as_bytes(),
                2,
                TargetUnion::ModRevision(1),
            )
        }));
        assert!(fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn an_explicit_hint_fences_the_absence_cohort_but_keeps_its_parent_and_barrier_live() {
        let mut fixture = fixture(11).await;
        let barrier = compare(b"routing-barrier", 2, TargetUnion::ModRevision(9));
        fixture.authority.checks.push(barrier.clone());
        let feeds = vec![
            "7:managed:c:f/placement/1".into(),
            "7:managed:c:f/placement/2".into(),
        ];
        let child = fixture
            .authority
            .bind_absent_assignments(&feeds)
            .await
            .unwrap();
        assert!(child.checks.contains(&barrier));
        for feed in &feeds {
            assert!(child.checks.contains(&compare(
                &fixture.authority.assignment_key(feed),
                2,
                TargetUnion::ModRevision(0)
            )));
        }
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(fixture
            .authority
            .bind_absent_assignments(&feeds)
            .await
            .is_err());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
        let too_many = (0..65).map(|n| format!("hint{n}")).collect::<Vec<_>>();
        assert!(fixture
            .authority
            .bind_absent_assignments(&too_many)
            .await
            .is_err());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn assignment_acceptance_coreads_owner_and_work_under_registration_and_rechecks_child() {
        let mut fixture = fixture(4).await;
        fixture.authority.local_capture_id = "worker".into();
        let registration = compare(b"registration", 4, TargetUnion::Lease(12));
        fixture.authority.checks.push(registration.clone());
        let assigned = fixture
            .authority
            .assigned("7:managed:c:f", 50, "coordinator", 3)
            .await
            .unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].compare, vec![registration.clone()]);
            assert_eq!(requests[0].success.len(), 2);
            assert_eq!((assigned.epoch, assigned.coordinator_epoch), (50, 3));
            assert_eq!(assigned.local_capture_id, "worker");
            assert_eq!(assigned.capture_id, "coordinator");
            assert!(assigned.checks.contains(&registration));
            for value in [
                TargetUnion::ModRevision(50),
                TargetUnion::Value(b"work".to_vec()),
                TargetUnion::CreateRevision(3),
                TargetUnion::Lease(4),
                TargetUnion::Value(b"coordinator".to_vec()),
            ] {
                assert!(assigned
                    .checks
                    .iter()
                    .any(|c| c.target_union == Some(value.clone())));
            }
        }
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(assigned.check().await.is_err());
        assert!(!*fixture.authority.failed.borrow());
    }
    #[tokio::test]
    async fn dispatcher_decodes_only_the_exact_revision_and_fences_its_value() {
        let fixture = fixture(4).await;
        let feed = "7:managed:c:f";
        let registration = &fixture.authority;
        let stale = registration
            .assigned_with::<()>(feed, 49, |_| panic!("decoded stale work"))
            .await;
        assert!(stale.err().unwrap().is::<AssignmentChanged>());
        assert!(registration
            .assigned_with(feed, 50, |_| Ok(("other".into(), 3, ())))
            .await
            .is_err());
        assert!(!registration.is_fenced());
        let (assigned, bytes) = registration
            .assigned_with(feed, 50, |bytes| {
                Ok(("coordinator".into(), 3, bytes.to_vec()))
            })
            .await
            .unwrap();
        assert_eq!(bytes, b"work");
        assert!(assigned.checks.contains(&compare(
            &registration.assignment_key(feed),
            3,
            TargetUnion::Value(bytes)
        )));
    }

    #[tokio::test]
    async fn assignment_acceptance_rejects_stale_owner_work_lease_postread_change_and_foreign_cluster(
    ) {
        // Mode8 changes the records after their atomic read, before the final
        // child compare. Only an invalid registration/cluster fences the parent.
        for mode in [5, 6, 7, 8, 9, 10] {
            let fixture = fixture(mode).await;
            assert!(
                fixture
                    .authority
                    .assigned("7:managed:c:f", 50, "coordinator", 3)
                    .await
                    .is_err(),
                "mode={mode}"
            );
            assert_eq!(
                *fixture.authority.failed.borrow(),
                matches!(mode, 9 | 10),
                "mode={mode}"
            );
        }
    }
    #[tokio::test]
    async fn cohort_intersection_retains_every_durable_and_local_failure_fence() {
        let fixture = fixture(2).await;
        let a = fixture
            .authority
            .bind_assignment("7:managed:c:f/a", 0)
            .await
            .unwrap();
        let b = fixture
            .authority
            .bind_assignment("7:managed:c:f/b", 0)
            .await
            .unwrap();
        let joined = Authority::intersect(&[a.clone(), b.clone(), a.clone()])
            .await
            .unwrap();
        assert_eq!(joined.checks.len(), a.checks.len() + b.checks.len());
        for check in a.checks.iter().chain(&b.checks) {
            assert!(joined.checks.contains(check));
        }
        b.fail();
        assert!(joined.check().await.is_err());
        a.check().await.unwrap();
        fixture.authority.check().await.unwrap();
        let b = fixture
            .authority
            .bind_assignment("7:managed:c:f/b", 0)
            .await
            .unwrap();
        let joined = Authority::intersect(&[a, b]).await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(joined.check().await.is_err());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn full_progress_cohort_retains_every_member_and_rejects_overflow() {
        let fixture = fixture(2).await;
        let mut members = Vec::new();
        for n in 0..MAX_AUTHORITY_COHORT {
            members.push(
                fixture
                    .authority
                    .bind_assignment(&format!("7:managed:c:f/range-{n}"), 0)
                    .await
                    .unwrap(),
            );
        }
        let joined = Authority::intersect(&members).await.unwrap();
        for member in &members {
            for check in &member.checks {
                assert!(joined.checks.contains(check));
            }
        }
        let mut overflow = members.clone();
        overflow.push(members[0].clone());
        assert!(Authority::intersect(&overflow).await.is_err());
        members.last().unwrap().fail();
        assert!(joined.check().await.is_err());
        members[0].check().await.unwrap();
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn progress_cohort_acceptance_bindings_and_intersection_share_the_full_bound() {
        let fixture = fixture(4).await;
        let roles = (0..MAX_AUTHORITY_COHORT)
            .map(|n| (format!("wide-role-{n}"), 50, "coordinator".into(), 3))
            .collect::<Vec<_>>();
        let accepted = fixture.authority.assigned_many(&roles).await.unwrap();
        let groups = accepted
            .into_iter()
            .enumerate()
            .map(|(n, child)| {
                (
                    child,
                    vec![("wide-catalog".into(), 50), (format!("wide-hint-{n}"), 50)],
                )
            })
            .collect::<Vec<_>>();
        let bound = Authority::bind_assignment_groups(&groups).await.unwrap();
        let joined = Authority::intersect(&bound).await.unwrap();
        assert_eq!(bound.len(), MAX_AUTHORITY_COHORT);
        for (n, child) in bound.iter().enumerate() {
            let own = fixture.authority.assignment_key(&format!("wide-hint-{n}"));
            assert!(child.checks.iter().any(|c| c.key == own));
            for check in &child.checks {
                assert!(joined.checks.contains(check));
            }
        }
        let mut overflow = roles.clone();
        overflow.push(roles[0].clone());
        assert!(fixture.authority.assigned_many(&overflow).await.is_err());
        bound.last().unwrap().fail();
        assert!(joined.check().await.is_err());
        for child in &bound[..bound.len() - 1] {
            child.check().await.unwrap();
        }
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn cohort_intersection_rejects_conflicts_context_and_unbounded_compares() {
        let fixture = fixture(2).await;
        let a = fixture
            .authority
            .bind_assignment("7:managed:c:f/a", 0)
            .await
            .unwrap();
        let mut conflict = a.child();
        conflict.checks[0].target_union = Some(TargetUnion::Version(1));
        assert!(Authority::intersect(&[a.clone(), conflict]).await.is_err());
        let mut other = a.child();
        other.coordinator_epoch += 1;
        assert!(Authority::intersect(&[a.clone(), other]).await.is_err());
        let mut large = a.child();
        for n in 0..121 {
            large.checks.push(compare(
                format!("key{n}").as_bytes(),
                0,
                TargetUnion::Version(0),
            ));
        }
        assert!(Authority::intersect(&[large]).await.is_err());
        assert!(Authority::intersect(&[]).await.is_err());
        a.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_busy_native_layout_gate_skips_background_admission_without_fencing_parent() {
        let fixture = fixture(3).await;
        let attempt = tokio::time::timeout(
            Duration::from_secs(2),
            fixture.authority.try_admit("source-spans"),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(attempt.is_none());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_changed_routing_hint_fences_only_its_child_operation() {
        let fixture = fixture(2).await;
        let child = fixture
            .authority
            .bind_assignment("7:managed:c:f/hint", 0)
            .await
            .unwrap();
        child.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(*child.failed.borrow());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_fenced_parent_invalidates_every_derived_operation_even_if_etcd_still_matches() {
        let fixture = fixture(2).await;
        let child = fixture
            .authority
            .bind_assignment("7:managed:c:f/hint", 0)
            .await
            .unwrap();
        let grandchild = child
            .bind_assignment("7:managed:c:f/slot", 0)
            .await
            .unwrap();
        grandchild.check().await.unwrap();
        fixture.authority.fail();
        assert!(grandchild.check().await.is_err());
    }
    #[tokio::test]
    async fn cancelling_an_assignment_commit_fences_the_coordinator_with_an_uncertain_outcome() {
        let fixture = fixture(0).await;
        let authority = fixture.authority.clone();
        let request = tokio::spawn(async move {
            authority
                .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), fixture.state.entered.notified())
            .await
            .unwrap();
        assert!(!*fixture.authority.failed.borrow());
        request.abort();
        let _ = request.await;
        assert!(*fixture.authority.failed.borrow());
        assert_eq!(fixture.state.commits.lock().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn a_declined_assignment_compare_has_a_known_outcome_and_keeps_the_coordinator_alive() {
        let fixture = fixture(1).await;
        let error = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>());
        assert!(!*fixture.authority.failed.borrow());
        let commits = fixture.state.commits.lock().unwrap();
        let checks = &commits[0].compare;
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::CreateRevision(9))));
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::Lease(4))));
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::ModRevision(0))));
    }
    #[tokio::test]
    async fn a_declined_assignment_at_the_current_revision_does_not_fence_the_coordinator() {
        let fixture = fixture(14).await;
        let error = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>(), "{error:#}");
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
        let commits = fixture.state.commits.lock().unwrap();
        assert!(commits
            .iter()
            .flat_map(|request| &request.compare)
            .any(|check| check.target_union == Some(TargetUnion::ModRevision(50))));
    }
    #[tokio::test]
    async fn feed_fencing_uses_the_assignment_revision_without_changing_coordinator_or_gc_identity()
    {
        let fixture = fixture(2).await;
        let assigned = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .unwrap();
        assert_eq!(assigned.epoch, 50);
        assert_eq!(assigned.coordinator_epoch, 3);
        assert_eq!(
            crate::gc_scope::Scope::new(&assigned, Some(50))
                .unwrap()
                .fence
                .owner,
            3
        );
        assigned.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(assigned.check().await.is_err());
        assert!(*assigned.failed.borrow());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
    }
}
