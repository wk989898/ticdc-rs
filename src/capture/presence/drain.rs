//! Source-scoped drain admission, persisted independently of writer authorities.
use super::*;
use serde::{Deserialize, Serialize};
pub(crate) mod local;
pub(crate) use local::Local;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub(crate) capture: String,
    pub(crate) registration_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Registration {
    pub(crate) capture: String,
    pub(crate) address: String,
    pub(crate) epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    source: u64,
    target: Option<Target>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    clearing: Option<Target>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completed: Option<Target>,
}

#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    pub(crate) source: u64,
    pub(crate) target: Option<Target>,
    pub(crate) clearing: Option<Target>,
    pub(crate) completed: Option<Target>,
    pub(crate) revision: u64,
}
impl Snapshot {
    fn decode(source: u64, record: AssignmentRecord) -> Result<Self> {
        ensure!(source > 0, "invalid drain source");
        let Some((bytes, revision)) = record else {
            return Ok(Self {
                source,
                target: None,
                clearing: None,
                completed: None,
                revision: 0,
            });
        };
        ensure!(
            revision > 0 && revision <= i64::MAX as u64,
            "invalid drain epoch"
        );
        let state: State = serde_json::from_slice(&bytes)?;
        ensure!(state.source == source, "foreign drain source");
        ensure!(
            state.target.is_none() || state.clearing.is_none(),
            "active drain is also clearing"
        );
        ensure!(
            state.clearing.is_none() || state.clearing == state.completed,
            "drain clear does not match completed target"
        );
        for target in [&state.target, &state.clearing, &state.completed]
            .into_iter()
            .flatten()
        {
            ensure!(
                !target.capture.is_empty()
                    && target.registration_epoch > 0
                    && target.registration_epoch <= i64::MAX as u64,
                "invalid drain target"
            );
        }
        Ok(Self {
            source,
            target: state.target,
            clearing: state.clearing,
            completed: state.completed,
            revision,
        })
    }

    pub(crate) fn permits(&self, capture: &str) -> bool {
        self.target
            .as_ref()
            .is_none_or(|target| target.capture != capture)
    }

    fn compare(&self, authority: &Authority) -> Compare {
        compare(
            &authority.assignment_key(&role(self.source)),
            2,
            TargetUnion::ModRevision(self.revision as i64),
        )
    }
}

fn role(source: u64) -> String {
    format!("source:{source}:capture-drain-target")
}

impl Authority {
    pub(crate) async fn capture_registrations(&self) -> Result<Vec<Registration>> {
        self.check().await?;
        let prefix = format!("/tidb/cdc/{}/__cdc_meta__/capture/", self.cdc_cluster).into_bytes();
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().range(RangeRequest {
                key: prefix.clone(),
                range_end: crate::discovery::prefix_end(&prefix),
                ..Default::default()
            }),
        )
        .await
        .context("capture epoch inventory timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        let mut seen = crate::compat::collections::BTreeSet::new();
        let mut registrations = Vec::new();
        for record in response.kvs {
            let value: serde_json::Value = serde_json::from_slice(&record.value)?;
            let capture = value["id"].as_str().context("capture ID missing")?;
            let address = value["address"]
                .as_str()
                .context("capture address missing")?;
            ensure!(
                !capture.is_empty()
                    && !address.is_empty()
                    && seen.insert(capture.to_owned())
                    && record.key == [prefix.as_slice(), capture.as_bytes()].concat()
                    && record.create_revision > 0
                    && record.lease != 0,
                "invalid capture registration"
            );
            registrations.push(Registration {
                capture: capture.into(),
                address: address.into(),
                epoch: record.create_revision as u64,
            });
        }
        registrations.sort_by(|a, b| a.capture.cmp(&b.capture));
        self.check().await?;
        Ok(registrations)
    }

    pub(crate) async fn drain_target(&self, source: u64) -> Result<Snapshot> {
        Snapshot::decode(source, self.assignment(&role(source)).await?)
    }

    /// Check the capture registration and drain target at one etcd revision.
    /// A brief ReadIndex stall can outlast one RPC. Use the second read's
    /// budget for a retry, never for a cached result or a write proof.
    pub(crate) async fn registered_drain_target(&self, source: u64) -> Result<Snapshot> {
        let key = self.assignment_key(&role(source));
        let request = TxnRequest {
            compare: self.checks.clone(),
            success: vec![RequestOp {
                request: Some(Request::RequestRange(RangeRequest {
                    key: key.clone(),
                    ..Default::default()
                })),
            }],
            failure: vec![],
        };
        let mut client = self.client.clone();
        let deadline = Instant::now() + RPC;
        let authority = self.clone();
        let read = lease_io::handle()?.spawn(async move {
            if authority.is_fenced() {
                return Err(OwnershipChanged("capture is fenced").into());
            }
            let first = tokio::time::timeout_at(deadline, client.txn(request.clone())).await;
            let reply = match first {
                Ok(Ok(reply)) => reply,
                Ok(Err(status)) if !retryable_transport(&status) => return Err(status.into()),
                _ => {
                    if authority.is_fenced() {
                        return Err(OwnershipChanged("capture is fenced").into());
                    }
                    tokio::time::timeout_at(deadline + RPC, client.txn(request))
                        .await
                        .context("capture drain read timed out")??
                }
            }
            .into_inner();
            current_ownership(reply.header, reply.succeeded, authority.etcd_cluster)?;
            Ok::<_, anyhow::Error>(reply.responses)
        });
        let responses = AbortOnDropHandle::new(read)
            .await
            .context("capture drain read task failed")?
            .inspect_err(|_| self.fail())?;
        if self.is_fenced() {
            return Err(OwnershipChanged("capture is fenced").into());
        }
        let mut records = assignment_snapshot_records(&[key], responses)?;
        Snapshot::decode(source, records.pop().context("missing drain response")?)
    }

    pub(crate) async fn schedulable_captures(&self, source: u64) -> Result<Vec<(String, String)>> {
        let snapshot = self.drain_target(source).await?;
        Ok(self
            .captures()
            .await?
            .into_iter()
            .filter(|(id, _)| snapshot.permits(id))
            .collect())
    }

    /// Recheck a selection atomically with assignment publication. Drain clear
    /// and target changes cannot silently admit a selection from an old view.
    pub(crate) async fn assign_schedulable(
        &self,
        source: u64,
        feed: &str,
        value: Vec<u8>,
        capture: &str,
    ) -> Result<Authority> {
        let snapshot = self.drain_target(source).await?;
        ensure!(snapshot.permits(capture), "capture is draining");
        self.assign_with_admission(feed, value, capture, &[snapshot.compare(self)])
            .await
    }

    /// The coordinator serializes activation with logical placement. A record
    /// remains active until removal and the clear protocol have converged.
    pub(crate) async fn begin_drain(&self, source: u64, capture: &str) -> Result<Snapshot> {
        ensure!(
            source > 0 && !capture.is_empty(),
            "invalid drain target/source"
        );
        ensure!(capture != self.capture_id, "cannot drain the coordinator");
        let old = self.drain_target(source).await?;
        ensure!(
            old.clearing.is_none(),
            "previous drain clear is not acknowledged"
        );
        if let Some(target) = &old.target {
            ensure!(target.capture == capture, "another capture drain is active");
        }
        let key = format!(
            "/tidb/cdc/{}/__cdc_meta__/capture/{capture}",
            self.cdc_cluster
        )
        .into_bytes();
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            }),
        )
        .await
        .context("drain capture lookup timed out")??
        .into_inner();
        ensure!(
            cluster(response.header)? == self.etcd_cluster,
            "etcd cluster changed"
        );
        ensure!(response.kvs.len() == 1, "drain capture is absent");
        let registration = &response.kvs[0];
        ensure!(
            registration.key == key && registration.create_revision > 0 && registration.lease != 0,
            "invalid drain capture registration"
        );
        let target = Target {
            capture: capture.into(),
            registration_epoch: registration.create_revision as u64,
        };
        if old.target.as_ref() == Some(&target) {
            return Ok(old);
        }
        self.commit_drain(
            &old,
            State {
                source,
                target: Some(target),
                clearing: None,
                completed: old.completed.clone(),
            },
            &[
                compare(
                    &key,
                    1,
                    TargetUnion::CreateRevision(registration.create_revision),
                ),
                compare(&key, 4, TargetUnion::Lease(registration.lease)),
                compare(&key, 3, TargetUnion::Value(registration.value.clone())),
            ],
        )
        .await
    }

    // The caller owns convergence checks. The exact epoch compare prevents an
    // old completion/clear acknowledgement from retiring a newer session.
    pub(crate) async fn clear_drain(&self, snapshot: &Snapshot) -> Result<Snapshot> {
        ensure!(snapshot.target.is_some(), "no active drain to clear");
        self.commit_drain(
            snapshot,
            State {
                source: snapshot.source,
                target: None,
                clearing: snapshot.target.clone(),
                completed: snapshot.target.clone(),
            },
            &[],
        )
        .await
    }

    pub(crate) async fn finish_drain_clear(&self, snapshot: &Snapshot) -> Result<Snapshot> {
        ensure!(
            snapshot.target.is_none() && snapshot.clearing.is_some(),
            "no drain clear to finish"
        );
        self.commit_drain(
            snapshot,
            State {
                source: snapshot.source,
                target: None,
                clearing: None,
                completed: snapshot.completed.clone(),
            },
            &[],
        )
        .await
    }

    async fn commit_drain(
        &self,
        old: &Snapshot,
        state: State,
        extra: &[Compare],
    ) -> Result<Snapshot> {
        self.check().await?;
        ensure!(state.source == old.source, "foreign drain transition");
        let value = serde_json::to_vec(&state)?;
        let mut checks = self.checks.clone();
        checks.push(old.compare(self));
        checks.extend_from_slice(extra);
        ensure!(checks.len() <= 120, "drain admission exceeds compare limit");
        let mut pending = PendingAssignment(Some(self.failed.clone()));
        let response = tokio::time::timeout(
            RPC,
            self.client.clone().txn(TxnRequest {
                compare: checks,
                success: vec![put(&self.assignment_key(&role(old.source)), &value, 0)],
                failure: vec![],
            }),
        )
        .await
        .context("drain publication timed out; outcome uncertain")??
        .into_inner();
        let header = response
            .header
            .context("missing drain publication header")?;
        ensure!(
            cluster(Some(header))? == self.etcd_cluster,
            "etcd cluster changed"
        );
        if !response.succeeded {
            pending.0.take();
            self.check().await?;
            return Err(AssignmentChanged.into());
        }
        ensure!(
            header.revision > old.revision as i64,
            "invalid drain publication epoch"
        );
        pending.0.take();
        Snapshot::decode(old.source, Some((value, header.revision as u64)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_and_registration_epochs_reject_foreign_or_malformed_state() {
        let encoded = |source, capture: &str, registration_epoch| {
            serde_json::to_vec(&State {
                source,
                clearing: None,
                completed: None,
                target: Some(Target {
                    capture: capture.into(),
                    registration_epoch,
                }),
            })
            .unwrap()
        };
        let snapshot = Snapshot::decode(7, Some((encoded(7, "worker", 11), 17))).unwrap();
        assert!(!snapshot.permits("worker"));
        assert!(snapshot.permits("peer"));
        assert_eq!(snapshot.target.unwrap().registration_epoch, 11);
        for (bytes, revision) in [
            (encoded(8, "worker", 11), 17),
            (encoded(7, "", 11), 17),
            (encoded(7, "worker", 0), 17),
            (encoded(7, "worker", 11), 0),
            (encoded(7, "worker", u64::MAX), 17),
        ] {
            assert!(Snapshot::decode(7, Some((bytes, revision))).is_err());
        }
        assert!(Snapshot::decode(0, None).is_err());
        assert!(Snapshot::decode(7, None).unwrap().permits("worker"));
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_drain_admission_is_source_scoped_and_does_not_fence_live_writers() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("drain-test-{}", uuid::Uuid::new_v4());
        let mut owner =
            Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0)
                .await
                .unwrap();
        let mut worker =
            Presence::register(&endpoint, &cluster, "127.0.0.1:2", watch::channel(false).0)
                .await
                .unwrap();
        assert!(owner.try_lead().await.unwrap());
        let root = owner.authority().unwrap();
        let capture = worker.capture_id.clone();
        let registrations = root.capture_registrations().await.unwrap();
        assert_eq!(registrations.len(), 2);
        assert!(registrations
            .iter()
            .any(|r| r.capture == capture && r.epoch == worker.registration().epoch));
        let before = root.drain_target(7).await.unwrap();
        let live = root
            .assign_schedulable(7, "live", b"work".to_vec(), &capture)
            .await
            .unwrap();
        let hint_key = crate::dispatcher::hint("drain-hinted-source", 114);
        let hint = root
            .assign(
                &hint_key,
                serde_json::to_vec(&crate::dispatcher::Target {
                    capture: capture.clone(),
                    address: "127.0.0.1:2".into(),
                })
                .unwrap(),
                &capture,
            )
            .await
            .unwrap();
        let active = root.begin_drain(7, &capture).await.unwrap();
        let observed = worker
            .registration()
            .registered_drain_target(7)
            .await
            .unwrap();
        assert_eq!(observed.revision, active.revision);
        assert_eq!(observed.target, active.target);
        assert!(!observed.permits(&capture));
        let eligible = root.schedulable_captures(7).await.unwrap();
        let fresh = crate::dispatcher::target_in(&root, "drain-hinted-source", 114, &eligible)
            .await
            .unwrap();
        assert_eq!(fresh.0.capture, owner.capture_id);
        assert_eq!(fresh.1, hint.epoch);
        let existing = crate::dispatcher::target(&root, "drain-hinted-source", 114)
            .await
            .unwrap();
        assert_eq!(existing.0.capture, capture);
        assert_eq!(existing.1, hint.epoch);
        let hinted_writer = root.bind_assignment(&hint_key, fresh.1).await.unwrap();
        hinted_writer.check().await.unwrap();
        let stale = root
            .assign_with_admission("stale-view", vec![], &capture, &[before.compare(&root)])
            .await
            .err()
            .unwrap();
        assert!(stale.is::<AssignmentChanged>());
        assert_eq!(
            active.target.as_ref().unwrap().registration_epoch,
            worker.registration().epoch
        );
        assert_eq!(
            root.begin_drain(7, &capture).await.unwrap().revision,
            active.revision
        );
        assert!(root
            .assign_schedulable(7, "blocked", vec![], &capture)
            .await
            .is_err());
        live.check().await.unwrap();
        let other = root
            .assign_schedulable(8, "other-source", vec![], &capture)
            .await
            .unwrap();
        assert!(!root
            .schedulable_captures(7)
            .await
            .unwrap()
            .iter()
            .any(|(id, _)| id == &capture));
        assert!(root
            .schedulable_captures(8)
            .await
            .unwrap()
            .iter()
            .any(|(id, _)| id == &capture));
        root.assign(
            &hint_key,
            serde_json::to_vec(&crate::dispatcher::Target {
                capture: owner.capture_id.clone(),
                address: "127.0.0.1:1".into(),
            })
            .unwrap(),
            &owner.capture_id,
        )
        .await
        .unwrap();
        assert!(hinted_writer.check().await.is_err());
        root.check().await.unwrap();
        let cleared = root.clear_drain(&active).await.unwrap();
        assert!(cleared.revision > active.revision && cleared.target.is_none());
        assert!(root.begin_drain(7, &capture).await.is_err());
        assert_eq!(cleared.clearing, active.target);
        let cleared = root.finish_drain_clear(&cleared).await.unwrap();
        assert!(cleared.clearing.is_none() && cleared.completed == active.target);
        let replacement = root.begin_drain(7, &capture).await.unwrap();
        assert!(root
            .clear_drain(&active)
            .await
            .unwrap_err()
            .is::<AssignmentChanged>());
        assert_eq!(
            root.drain_target(7).await.unwrap().revision,
            replacement.revision
        );
        live.check().await.unwrap();
        other.check().await.unwrap();
        assert!(root.begin_drain(7, &owner.capture_id).await.is_err());
        // Recreate only this private test capture's membership key. A new
        // process with the same ID must get a new session/registration epoch.
        let key = format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/{capture}").into_bytes();
        let saved = root
            .client
            .clone()
            .range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs
            .remove(0);
        root.client
            .clone()
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        root.client
            .clone()
            .txn(TxnRequest {
                success: vec![put(&key, &saved.value, saved.lease)],
                ..Default::default()
            })
            .await
            .unwrap();
        let restarted = root.begin_drain(7, &capture).await.unwrap();
        assert!(restarted.revision > replacement.revision);
        assert!(
            restarted.target.as_ref().unwrap().registration_epoch
                > replacement.target.as_ref().unwrap().registration_epoch
        );
        assert!(root
            .clear_drain(&replacement)
            .await
            .unwrap_err()
            .is::<AssignmentChanged>());
        assert!(live.check().await.is_err());
        root.check().await.unwrap();
        worker.close().await;
        owner.close().await;
    }
}
