//! Bounded request-scoped metadata transactions. A transaction may compare
//! siblings together, but a returned child only inherits its own fences.
use super::*;
use crate::compat::collections::{BTreeMap, BTreeSet};

// Admission and progress batching share a bound that leaves room for present hints.
const MAX_MEMBERS: usize = MAX_AUTHORITY_COHORT;

fn combined(members: &[Authority]) -> Result<Vec<Compare>> {
    ensure!(
        !members.is_empty() && members.len() <= MAX_MEMBERS,
        "invalid assignment cohort size"
    );
    let first = &members[0];
    let mut checks = Vec::new();
    for member in members {
        ensure!(
            member.etcd_cluster == first.etcd_cluster
                && member.cdc_cluster == first.cdc_cluster
                && member.coordinator_epoch == first.coordinator_epoch
                && member.capture_id == first.capture_id
                && member.local_capture_id == first.local_capture_id,
            "incompatible assignment cohort"
        );
        if *member.failed.borrow() || member.ancestors.iter().any(|a| *a.borrow()) {
            return Err(OwnershipChanged("assignment cohort is fenced").into());
        }
        for check in &member.checks {
            if checks.contains(check) {
                continue;
            }
            ensure!(
                !checks.iter().any(|prior: &Compare| prior.key == check.key
                    && prior.target == check.target
                    && prior.range_end == check.range_end),
                "conflicting assignment cohort fences"
            );
            checks.push(check.clone());
        }
    }
    ensure!(
        checks.len() <= 120,
        "assignment cohort exceeds compare limit"
    );
    Ok(checks)
}

impl Authority {
    /// One fresh read of the union, then separate value/revision checks for
    /// each child. A changed hint must not invalidate an unrelated sibling.
    pub(crate) async fn bind_assignment_groups(
        members: &[(Self, Vec<(String, u64)>)],
    ) -> Result<Vec<Self>> {
        combined(&members.iter().map(|(a, _)| a.clone()).collect::<Vec<_>>())?;
        let first = &members[0].0;
        let mut wanted = BTreeMap::new();
        for (_, bindings) in members {
            ensure!(!bindings.is_empty(), "empty assignment binding group");
            let mut seen = BTreeSet::new();
            for (name, revision) in bindings {
                let key = first.assignment_key(name);
                ensure!(seen.insert(key.clone()), "duplicate assignment binding");
                if let Some(prior) = wanted.insert(key, *revision) {
                    ensure!(prior == *revision, "conflicting assignment revisions");
                }
            }
        }
        let keys = wanted.keys().cloned().collect::<Vec<_>>();
        let records = assignment_snapshot_records(&keys, first.assignment_snapshot(&keys).await?)?;
        let mut observed = BTreeMap::new();
        for ((key, expected), record) in wanted.into_iter().zip(records) {
            ensure!(expected <= i64::MAX as u64, "invalid assignment revision");
            if record.as_ref().map_or(0, |(_, r)| *r) != expected {
                return Err(AssignmentChanged.into());
            }
            let mut checks = vec![compare(&key, 2, TargetUnion::ModRevision(expected as i64))];
            if let Some((value, _)) = record {
                checks.push(compare(&key, 3, TargetUnion::Value(value)));
            }
            observed.insert(key, checks);
        }
        members
            .iter()
            .map(|(parent, bindings)| {
                let mut child = parent.child();
                for (name, _) in bindings {
                    child
                        .checks
                        .extend(observed[&first.assignment_key(name)].clone());
                }
                ensure!(
                    child.checks.len() <= 120,
                    "assignment group exceeds compare limit"
                );
                Ok(child)
            })
            .collect()
    }

    /// Atomically admit independent roles onto one leased capture. Existing
    /// identical work retains its epoch; every changed role uses the same new
    /// etcd revision, so callers must identify acknowledgements by role too.
    pub(crate) async fn assign_many(
        members: &[(Self, String, Vec<u8>)],
        capture: &str,
    ) -> Result<Vec<Self>> {
        let mut checks = combined(
            &members
                .iter()
                .map(|(a, _, _)| a.clone())
                .collect::<Vec<_>>(),
        )?;
        let first = &members[0].0;
        let target_key = format!(
            "/tidb/cdc/{}/__cdc_meta__/capture/{capture}",
            first.cdc_cluster
        )
        .into_bytes();
        let keys = members
            .iter()
            .map(|(_, role, _)| first.assignment_key(role))
            .collect::<Vec<_>>();
        ensure!(
            keys.iter().collect::<BTreeSet<_>>().len() == keys.len(),
            "duplicate assignment role"
        );
        ensure!(
            members
                .iter()
                .map(|(_, role, value)| role.len().saturating_add(value.len()))
                .sum::<usize>()
                <= 1 << 20,
            "assignment cohort exceeds byte limit"
        );
        let mut reads = vec![RequestOp {
            request: Some(Request::RequestRange(RangeRequest {
                key: target_key.clone(),
                ..Default::default()
            })),
        }];
        reads.extend(keys.iter().map(|key| RequestOp {
            request: Some(Request::RequestRange(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })),
        }));
        let response = tokio::time::timeout(
            RPC,
            first.client.clone().txn(TxnRequest {
                compare: checks.clone(),
                success: reads,
                failure: vec![],
            }),
        )
        .await
        .context("assignment cohort read timed out")??
        .into_inner();
        current_ownership(response.header, response.succeeded, first.etcd_cluster)?;
        let mut responses = response.responses.into_iter();
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(target)) =
            responses.next().and_then(|r| r.response)
        else {
            bail!("missing target capture response");
        };
        ensure!(target.kvs.len() == 1, "assignment target capture absent");
        let target = target.kvs.into_iter().next().unwrap();
        ensure!(
            target.key == target_key && target.lease != 0 && target.create_revision > 0,
            "invalid assignment target registration"
        );
        let target_checks = vec![
            compare(
                &target.key,
                1,
                TargetUnion::CreateRevision(target.create_revision),
            ),
            compare(&target.key, 4, TargetUnion::Lease(target.lease)),
            compare(&target.key, 3, TargetUnion::Value(target.value)),
        ];
        checks.extend(target_checks.clone());
        let records = assignment_snapshot_records(&keys, responses.collect())?;
        let mut writes = Vec::new();
        for ((key, (_, _, value)), record) in keys.iter().zip(members).zip(&records) {
            checks.push(compare(
                key,
                2,
                TargetUnion::ModRevision(record.as_ref().map_or(0, |(_, r)| *r as i64)),
            ));
            if let Some((old, _)) = record {
                checks.push(compare(key, 3, TargetUnion::Value(old.clone())));
            }
            if record.as_ref().is_none_or(|(old, _)| old != value) {
                writes.push(put(key, value, 0));
            }
        }
        ensure!(
            checks.len() <= 128,
            "assignment cohort exceeds transaction limit"
        );
        let mut pending = members
            .iter()
            .map(|(a, _, _)| PendingAssignment(Some(a.failed.clone())))
            .collect::<Vec<_>>();
        let response = tokio::time::timeout(
            RPC,
            first.client.clone().txn(TxnRequest {
                compare: checks,
                success: writes,
                failure: vec![],
            }),
        )
        .await
        .context("assignment cohort commit timed out; outcome uncertain")??
        .into_inner();
        let header = response
            .header
            .context("missing assignment cohort header")?;
        ensure!(
            cluster(Some(header))? == first.etcd_cluster && header.revision > 0,
            "invalid assignment cohort cluster or revision"
        );
        for guard in &mut pending {
            guard.0.take();
        }
        current_ownership(Some(header), response.succeeded, first.etcd_cluster)?;
        members
            .iter()
            .zip(keys)
            .zip(records)
            .map(|(((parent, _, value), key), record)| {
                let revision = match record {
                    Some((old, revision)) if old == *value => revision,
                    prior => {
                        ensure!(
                            header.revision > prior.as_ref().map_or(0, |(_, r)| *r as i64)
                                && header.revision > parent.coordinator_epoch as i64,
                            "invalid assignment cohort revision"
                        );
                        header.revision as u64
                    }
                };
                let mut child = parent.child();
                child.checks.extend(target_checks.clone());
                child.checks.extend([
                    compare(&key, 2, TargetUnion::ModRevision(revision as i64)),
                    compare(&key, 3, TargetUnion::Value(value.clone())),
                ]);
                child.epoch = revision;
                Ok(child)
            })
            .collect()
    }

    /// Read the FIFO owner and all roles under this registration, then confirm
    /// their union once. No returned authority inherits a sibling's role.
    pub(crate) async fn assigned_many(
        &self,
        roles: &[(String, u64, String, u64)],
    ) -> Result<Vec<Self>> {
        ensure!(
            !roles.is_empty() && roles.len() <= MAX_MEMBERS,
            "invalid accepted cohort size"
        );
        let keys = roles
            .iter()
            .map(|(role, revision, _, _)| {
                ensure!(
                    *revision > 0 && *revision <= i64::MAX as u64,
                    "invalid accepted revision"
                );
                Ok(self.assignment_key(role))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            keys.iter().collect::<BTreeSet<_>>().len() == keys.len(),
            "duplicate accepted role"
        );
        if *self.failed.borrow() || self.ancestors.iter().any(|a| *a.borrow()) {
            return Err(OwnershipChanged("registration is fenced").into());
        }
        let owner_prefix =
            format!("/tidb/cdc/{}/__cdc_meta__/owner", self.cdc_cluster).into_bytes();
        let mut reads = vec![RequestOp {
            request: Some(Request::RequestRange(RangeRequest {
                key: owner_prefix.clone(),
                range_end: crate::discovery::prefix_end(&owner_prefix),
                sort_order: 1,
                sort_target: 2,
                limit: 1,
                ..Default::default()
            })),
        }];
        reads.extend(keys.iter().map(|key| RequestOp {
            request: Some(Request::RequestRange(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })),
        }));
        let response = async {
            let response = tokio::time::timeout(
                RPC,
                self.client.clone().txn(TxnRequest {
                    compare: self.checks.clone(),
                    success: reads,
                    failure: vec![],
                }),
            )
            .await
            .context("cohort ownership read timed out")??
            .into_inner();
            current_ownership(response.header, response.succeeded, self.etcd_cluster)?;
            Ok::<_, anyhow::Error>(response)
        }
        .await;
        if response.is_err() {
            self.fail();
        }
        let mut responses = response?.responses.into_iter();
        let Some(crate::etcdserverpb::response_op::Response::ResponseRange(owners)) =
            responses.next().and_then(|r| r.response)
        else {
            bail!("missing cohort owner response");
        };
        ensure!(owners.kvs.len() == 1, "cohort coordinator is absent");
        let owner = owners.kvs.into_iter().next().unwrap();
        ensure!(
            owner.key.starts_with(&owner_prefix) && owner.lease != 0 && owner.create_revision > 0,
            "invalid cohort coordinator"
        );
        let records = assignment_snapshot_records(&keys, responses.collect())?;
        let mut children = Vec::new();
        for (((_, revision, coordinator, epoch), key), record) in
            roles.iter().zip(keys).zip(records)
        {
            ensure!(
                owner.value == coordinator.as_bytes() && owner.create_revision as u64 == *epoch,
                "cohort coordinator changed"
            );
            let (value, actual) = record.ok_or(AssignmentChanged)?;
            if actual != *revision {
                return Err(AssignmentChanged.into());
            }
            let mut child = self.child();
            child.checks.extend([
                compare(
                    &owner.key,
                    1,
                    TargetUnion::CreateRevision(owner.create_revision),
                ),
                compare(&owner.key, 4, TargetUnion::Lease(owner.lease)),
                compare(&owner.key, 3, TargetUnion::Value(owner.value.clone())),
                compare(&key, 2, TargetUnion::ModRevision(*revision as i64)),
                compare(&key, 3, TargetUnion::Value(value)),
            ]);
            child.capture_id = coordinator.clone();
            child.coordinator_epoch = *epoch;
            child.epoch = *revision;
            children.push(child);
        }
        Self::intersect(&children).await?;
        Ok(children)
    }
}
