//! Leased native capture registrations and FIFO coordinator election candidates.
//! Owner acquisition is conditional; no other controller's records are replaced.
use crate::etcdserverpb::{
    compare::TargetUnion, kv_client::KvClient, lease_client::LeaseClient, request_op::Request,
    Compare, DeleteRangeRequest, LeaseGrantRequest, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseRevokeRequest, PutRequest, RangeRequest, RequestOp, ResponseHeader, TxnRequest,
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
use tonic::transport::Channel;

mod cohort;
pub(crate) mod drain;
mod lease_io;
#[cfg(test)]
mod session_ttl_tests;
#[cfg(test)]
mod failover_tests;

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
    let mut seen = std::collections::BTreeSet::new();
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
        use sha2::{Digest, Sha256};
        ManifestStore {
            client: self.client.clone(),
            checks: self.checks.clone(),
            etcd_cluster: self.etcd_cluster,
            key: format!(
                "/tidb/ticdc-rs/{}/checkpoints/{:x}",
                self.cdc_cluster,
                Sha256::digest(identity.as_bytes())
            )
            .into_bytes(),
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
                    result=keep_alive(keep,kv,grant.id,grant.ttl,granted_at + Duration::from_secs(grant.ttl as u64),authority.etcd_cluster,Arc::new(Mutex::new(ownership)),ready)=>result,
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
    pub(crate) async fn assignment(&self, feed: &str) -> Result<Option<(Vec<u8>, u64)>> {
        let key = self.assignment_key(feed);
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            }),
        )
        .await
        .context("maintainer assignment read timed out")??
        .into_inner();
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
        ensure!(commit_checks.len() <= 120, "assignment admission exceeds compare limit");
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
        authority.capture_id = coordinator.to_owned();
        authority.coordinator_epoch = coordinator_epoch;
        authority.epoch = revision;
        authority.check().await?;
        Ok(authority)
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
    pub(crate) async fn check(&self) -> Result<()> {
        let result = async {
            if self.is_fenced() {
                return Err(OwnershipChanged("controller or parent operation is fenced").into());
            }
            read_ownership(&mut self.client.clone(), &self.checks, self.etcd_cluster, Instant::now() + RPC).await?;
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
        let mut keys = std::collections::BTreeSet::new();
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
        let mut request = self.prepare_records(&value, vec![])?;
        if let Some(manifest) = manifest {
            request.compare.push(compare(
                &manifest.key,
                2,
                TargetUnion::ModRevision(manifest.revision),
            ));
        }
        self.commit_prepared(request).await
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
        ensure!(value.len() <= 1 << 20, ManifestCapacity("shared manifest exceeds 1 MiB"));
        let mut checks = self.checks.clone();
        checks.push(compare(
            &self.key,
            2,
            TargetUnion::ModRevision(self.revision),
        ));
        let mut success = vec![put(&self.key, value, 0)];
        let mut bytes = value.len();
        let mut keys = std::collections::BTreeSet::new();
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
            bytes <= 1 << 20 && checks.len().max(success.len()) <= 128,
            ManifestCapacity("atomic manifest and configuration transaction exceeds etcd limits")
        );
        Ok(TxnRequest {
            compare: checks,
            success,
            failure: vec![],
        })
    }

    pub(crate) async fn commit_prepared(&mut self, request: TxnRequest) -> Result<()> {
        let response = tokio::time::timeout(RPC, self.client.txn(request))
            .await
            .context("shared manifest commit timed out; outcome uncertain")??
            .into_inner();
        let header = response.header.context("missing manifest commit header")?;
        ensure!(
            cluster(Some(header))? == self.etcd_cluster,
            "etcd cluster changed during manifest commit"
        );
        ensure!(
            response.succeeded,
            "shared manifest revision or controller ownership changed"
        );
        ensure!(
            header.revision > self.revision,
            "invalid shared manifest commit revision"
        );
        self.revision = header.revision;
        Ok(())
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
include!("inline_tests.rs");

impl Presence {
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
        ensure!(capture_session_ttl >= 5, "capture session TTL must be at least 5 seconds");
        let connections = crate::source::endpoints::Connections::connect(pd, tls.clone()).await?;
        Self::register_bound_with_ttl(connections, cdc_cluster, address, failed, tls, capture_session_ttl).await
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
                        result=keep_alive(keep,kv,lease,ttl,granted_at + Duration::from_secs(ttl as u64),etcd_cluster,keep_checks,ready)=>result,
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
        }
    }
    pub(crate) async fn close(&mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        revoke(&mut self.lease_client, self.lease).await;
    }
}
#[cfg(test)]
include!("inline_tests_2.rs");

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
    matches!(status.code(), tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::Unknown | tonic::Code::DeadlineExceeded)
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
            match client.txn(TxnRequest { compare: checks.to_vec(), success: vec![], failure: vec![] }).await {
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
    }).await.context("worker ownership check timed out")?
}

async fn keep_alive(
    mut lease_client: LeaseClient<Channel>,
    mut client: KvClient<Channel>,
    lease: i64,
    ttl: i64,
    mut expires: Instant,
    etcd_cluster: u64,
    checks: Arc<Mutex<Vec<Compare>>>,
    ready: oneshot::Sender<()>,
) -> Result<()> {
    let mut ready = Some(ready);
    loop {
        ensure!(Instant::now() < expires, "etcd lease confirmation deadline elapsed");
        let (requests, incoming) = mpsc::channel(1);
        let mut sent_at = Instant::now();
        requests.send(LeaseKeepAliveRequest { id: lease }).await?;
        let stream = tokio::time::timeout_at(expires.min(sent_at + RPC),
            lease_client.lease_keep_alive(ReceiverStream::new(incoming))).await;
        match stream {
            Ok(Ok(stream)) => {
                let mut responses = stream.into_inner();
                loop {
                    let response = match tokio::time::timeout_at(expires.min(Instant::now() + RPC), responses.message()).await {
                        Ok(Ok(Some(response))) => response,
                        Ok(Err(status)) if !retryable_transport(&status) => return Err(status.into()),
                        _ => break,
                    };
                    // A late response cannot revive an authority whose last
                    // confirmed lease deadline has already elapsed.
                    ensure!(Instant::now() < expires, "etcd lease confirmation deadline elapsed");
                    let confirmed_ttl = response.ttl;
                    check_keepalive(response, lease, etcd_cluster)?;
                    // The server renews after this request was sent. Using its
                    // send time avoids extending the lease by network latency.
                    expires = sent_at + Duration::from_secs(confirmed_ttl.min(ttl) as u64);
                    ensure!(Instant::now() < expires, "etcd lease confirmation deadline elapsed");
                    let next = sent_at + Duration::from_secs((confirmed_ttl.min(ttl) / 3).max(1) as u64);
                    let ownership = checks.lock().await;
                    let started = Instant::now();
                    read_ownership(&mut client, &ownership, etcd_cluster, expires.min(Instant::now() + RPC)).await?;
                    crate::ticdc_metrics::CAPTURE.etcd_health.observe(started.elapsed().as_secs_f64());
                    drop(ownership);
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(());
                    }
                    tokio::time::sleep_until(next).await;
                    ensure!(Instant::now() < expires, "etcd lease confirmation deadline elapsed");
                    sent_at = Instant::now();
                    if requests.send(LeaseKeepAliveRequest { id: lease }).await.is_err() {
                        break;
                    }
                }
            }
            Ok(Err(status)) if !retryable_transport(&status) => return Err(status.into()),
            _ => {},
        }
        // Reopen only the same lease, within its last confirmed deadline.
        // Expiry, foreign headers and failed ownership compares return above.
        tokio::time::sleep_until(expires.min(Instant::now() + Duration::from_millis(50))).await;
    }
}

#[cfg(test)]
mod resignation_tests;

#[cfg(test)]
mod assignment_tests;
#[cfg(test)]
pub(crate) use assignment_tests::test_coordinator_assignment;
