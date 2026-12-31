//! Persisted publication frontier for feeds writing to one storage dataset.
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

pub(super) const PATH: &str = "_ticdc_rs/storage-group.json";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scope {
    schemas: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filter: Option<crate::filter::Spec>,
    start: u64,
}

impl Scope {
    pub(crate) fn new(filter: &crate::filter::Spec, start: u64) -> Option<Self> {
        (start > 0).then_some(())?;
        let schemas = filter.literal_schemas();
        Some(Self {
            filter: schemas.is_none().then(|| filter.clone()),
            schemas: schemas.unwrap_or_default(),
            start,
        })
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Owner {
    pub(crate) version: u8,
    pub(crate) feed: String,
    pub(crate) dataset: String,
}

/// A stopped member changes selection without rewinding the dataset frontier.
/// The exact before/after identities make a file-before-SQL retry idempotent.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ScopeChange {
    Member {
        before: Scope,
        after: Scope,
        old_token: String,
        new_token: String,
    },
    Pending {
        before: Scope,
        after: Scope,
        nonce: String,
    },
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Member {
    token: String,
    schemas: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filter: Option<crate::filter::Spec>,
    delivered: u64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Reset {
    token: String,
    at: u64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Pending {
    scope: Scope,
    nonce: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
    version: u8,
    owner_dataset: String,
    format: String,
    offered: u64,
    members: BTreeMap<String, Member>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pending: BTreeMap<String, Pending>,
    #[serde(default, skip_serializing_if = "is_zero")]
    admission_epoch: u64,
    retired: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    superseded: BTreeSet<String>,
    resume_token: Option<String>,
    reset: Option<Reset>,
}

fn is_zero(epoch: &u64) -> bool {
    *epoch == 0
}

#[derive(Debug)]
pub(crate) struct StartBeforeWatermark;

impl std::fmt::Display for StartBeforeWatermark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage member starts before the offered watermark")
    }
}

impl std::error::Error for StartBeforeWatermark {}

fn domain(feed: &str) -> Option<&str> {
    feed.rsplit_once(':')
        .map(|(root, _)| root)
        .filter(|root| root.contains(":managed:"))
}

impl State {
    pub(crate) fn new(
        owner: &Owner,
        format: &str,
        scope: &Scope,
        published: Option<(u64, Option<String>)>,
    ) -> Self {
        let (offered, resume_token) = published.unwrap_or((scope.start, None));
        Self {
            version: 1,
            owner_dataset: owner.dataset.clone(),
            format: format.into(),
            offered,
            members: BTreeMap::from([(
                owner.feed.clone(),
                Member {
                    token: owner.dataset.clone(),
                    schemas: scope.schemas.clone(),
                    filter: scope.filter.clone(),
                    delivered: offered,
                },
            )]),
            pending: BTreeMap::new(),
            admission_epoch: 0,
            retired: BTreeMap::new(),
            superseded: BTreeSet::new(),
            resume_token,
            reset: None,
        }
    }

    pub(crate) fn validate(&self, owner: &Owner, format: &str) -> Result<()> {
        ensure!(
            self.version == 1 && self.owner_dataset == owner.dataset && self.format == format,
            "storage dataset identity or file format changed"
        );
        Ok(())
    }

    pub(crate) fn admit(
        &mut self,
        owner: &Owner,
        format: &str,
        feed: &str,
        token: &str,
        scope: Option<&Scope>,
    ) -> Result<u64> {
        self.validate(owner, format)?;
        if let Some(member) = self.members.get(feed) {
            ensure!(
                member.token == token,
                "storage membership was retired or replaced"
            );
            if let Some(scope) = scope {
                ensure!(
                    member.schemas == scope.schemas && member.filter == scope.filter,
                    "storage member schema scope changed"
                );
            }
            return Ok(member.delivered);
        }
        let scope = scope
            .context("storage prefix belongs to an existing dataset without compatible sharing")?;
        ensure!(
            !self.retired.contains_key(token) && !self.superseded.contains(token),
            "storage membership was retired"
        );
        self.check_admission(owner, feed, scope)?;
        self.pending.remove(feed);
        self.members.insert(
            feed.into(),
            Member {
                token: token.into(),
                schemas: scope.schemas.clone(),
                filter: scope.filter.clone(),
                delivered: scope.start,
            },
        );
        Ok(scope.start)
    }

    fn check_admission(&self, owner: &Owner, feed: &str, scope: &Scope) -> Result<()> {
        ensure!(
            self.reset.is_none(),
            "storage dataset checkpoint reset is incomplete"
        );
        ensure!(
            domain(feed).is_some() && domain(feed) == domain(&owner.feed),
            "storage dataset belongs to a different source or controller"
        );
        if scope.start < self.offered {
            return Err(StartBeforeWatermark.into());
        }
        if let Some(reserved) = self.pending.get(feed) {
            ensure!(
                &reserved.scope == scope,
                "storage admission reservation changed"
            );
        }
        Ok(())
    }

    fn admission_epoch(&mut self, epoch: u64) -> Result<()> {
        ensure!(
            epoch > 0 && epoch >= self.admission_epoch,
            "storage admission coordinator was replaced"
        );
        self.admission_epoch = epoch;
        Ok(())
    }

    pub(crate) fn reserve(
        &mut self,
        owner: &Owner,
        feed: &str,
        scope: &Scope,
        epoch: u64,
        nonce: &str,
    ) -> Result<()> {
        self.admission_epoch(epoch)?;
        ensure!(
            !self.members.contains_key(feed),
            "storage member already exists"
        );
        self.check_admission(owner, feed, scope)?;
        self.pending.insert(
            feed.into(),
            Pending {
                scope: scope.clone(),
                nonce: nonce.into(),
            },
        );
        Ok(())
    }

    pub(crate) fn reconcile(
        &mut self,
        owner: &Owner,
        feed: &str,
        epoch: u64,
        keep: impl Fn(&str, &str, &Scope) -> bool,
    ) -> Result<()> {
        self.reconcile_reservations(owner, feed, epoch, false, keep)
    }

    pub(crate) fn reconcile_reservations(
        &mut self,
        owner: &Owner,
        feed: &str,
        epoch: u64,
        preserve_current_peers: bool,
        keep: impl Fn(&str, &str, &Scope) -> bool,
    ) -> Result<()> {
        if domain(feed).is_none() || domain(feed) != domain(&owner.feed) {
            return Ok(());
        }
        let preserve_peers = preserve_current_peers && self.admission_epoch == epoch;
        self.admission_epoch(epoch)?;
        self.pending.retain(|reserved, pending| {
            (preserve_peers && reserved != feed) || keep(reserved, &pending.nonce, &pending.scope)
        });
        Ok(())
    }

    pub(crate) fn cancel(&mut self, feed: &str, nonce: &str, epoch: u64) {
        if epoch == self.admission_epoch
            && self
                .pending
                .get(feed)
                .is_some_and(|pending| pending.nonce == nonce)
        {
            self.pending.remove(feed);
        }
    }

    pub(super) fn contains(&self, feed: &str, token: &str) -> bool {
        self.members
            .get(feed)
            .is_some_and(|member| member.token == token)
    }

    pub(crate) fn plan_scope_change(
        &self,
        owner: &Owner,
        feed: &str,
        sql_token: Option<&str>,
        (before, after): (&Scope, &Scope),
        new_token: &str,
        epoch: u64,
    ) -> Result<ScopeChange> {
        self.check_scope_epoch(owner, feed, epoch)?;
        ensure!(
            before.start == after.start && before.start > 0,
            "storage scope update cannot change start-ts"
        );
        ensure!(
            self.reset.is_none(),
            "storage dataset checkpoint reset is incomplete"
        );
        if let Some(member) = self.members.get(feed) {
            ensure!(
                sql_token == Some(member.token.as_str()),
                "storage SQL and file membership differ"
            );
            ensure!(
                member.schemas == before.schemas && member.filter == before.filter,
                "storage member scope differs from update baseline"
            );
            ensure!(
                self.members.len() == 1 && self.pending.is_empty(),
                "a shared storage dataset cannot replace one member's selection"
            );
            ensure!(
                !new_token.is_empty()
                    && new_token != member.token
                    && !self.retired.contains_key(new_token)
                    && !self.superseded.contains(new_token),
                "invalid replacement storage token"
            );
            Ok(ScopeChange::Member {
                before: before.clone(),
                after: after.clone(),
                old_token: member.token.clone(),
                new_token: new_token.into(),
            })
        } else {
            let pending = self
                .pending
                .get(feed)
                .context("storage member is neither admitted nor reserved")?;
            ensure!(
                &pending.scope == before,
                "storage admission scope differs from update baseline"
            );
            Ok(ScopeChange::Pending {
                before: before.clone(),
                after: after.clone(),
                nonce: pending.nonce.clone(),
            })
        }
    }

    fn check_scope_epoch(&self, owner: &Owner, feed: &str, epoch: u64) -> Result<()> {
        ensure!(
            owner.version == 1 && self.owner_dataset == owner.dataset,
            "storage dataset identity changed during scope update"
        );
        ensure!(
            domain(feed).is_some() && domain(feed) == domain(&owner.feed),
            "storage dataset belongs to a different source or controller"
        );
        ensure!(
            epoch > 0 && epoch >= self.admission_epoch,
            "storage admission coordinator was replaced"
        );
        Ok(())
    }

    pub(crate) fn apply_scope_change(
        &mut self,
        owner: &Owner,
        feed: &str,
        change: &ScopeChange,
        epoch: u64,
    ) -> Result<()> {
        self.check_scope_epoch(owner, feed, epoch)?;
        ensure!(
            self.reset.is_none(),
            "storage dataset checkpoint reset is incomplete"
        );
        match change {
            ScopeChange::Member {
                before,
                after,
                old_token,
                new_token,
            } => {
                ensure!(
                    before.start == after.start
                        && before.start > 0
                        && !new_token.is_empty()
                        && old_token != new_token,
                    "invalid storage scope transition"
                );
                let member = self
                    .members
                    .get(feed)
                    .context("storage membership disappeared")?;
                if &member.token == new_token {
                    ensure!(
                        member.schemas == after.schemas
                            && member.filter == after.filter
                            && self.superseded.contains(old_token),
                        "storage scope transition was superseded"
                    );
                    self.admission_epoch = epoch;
                    return Ok(());
                }
                ensure!(
                    &member.token == old_token
                        && member.schemas == before.schemas
                        && member.filter == before.filter,
                    "storage scope update was superseded"
                );
                ensure!(
                    self.members.len() == 1 && self.pending.is_empty(),
                    "a shared storage dataset cannot replace one member's selection"
                );
                ensure!(
                    !self.retired.contains_key(new_token) && !self.superseded.contains(new_token),
                    "replacement storage token was retired"
                );
                self.superseded.insert(old_token.clone());
                let member = self.members.get_mut(feed).unwrap();
                member.token = new_token.clone();
                member.schemas = after.schemas.clone();
                member.filter = after.filter.clone();
            }
            ScopeChange::Pending {
                before,
                after,
                nonce,
            } => {
                ensure!(
                    before.start == after.start && before.start >= self.offered,
                    "storage admission starts before the offered watermark"
                );
                ensure!(
                    !self.members.contains_key(feed),
                    "storage reservation has already been admitted"
                );
                let pending = self
                    .pending
                    .get(feed)
                    .context("storage admission reservation disappeared")?;
                ensure!(
                    &pending.nonce == nonce
                        && (pending.scope == *before || pending.scope == *after),
                    "storage admission update was superseded"
                );
                self.pending.get_mut(feed).unwrap().scope = after.clone();
            }
        }
        self.admission_epoch = epoch;
        Ok(())
    }

    pub(crate) fn member_token(&self, feed: &str) -> Option<&str> {
        self.members.get(feed).map(|member| member.token.as_str())
    }

    pub(crate) fn offer(
        &mut self,
        feed: &str,
        token: &str,
        delivered: u64,
    ) -> Result<(u64, Option<String>)> {
        ensure!(
            self.reset.is_none(),
            "storage dataset checkpoint reset is incomplete"
        );
        let member = self
            .members
            .get_mut(feed)
            .filter(|m| m.token == token)
            .context("storage membership was retired or replaced")?;
        member.delivered = member.delivered.max(delivered);
        let frontier = self
            .members
            .values()
            .map(|member| member.delivered)
            .chain(self.pending.values().map(|candidate| candidate.scope.start))
            .min()
            .unwrap();
        self.offered = self.offered.max(frontier);
        Ok((self.offered, self.resume_token.clone()))
    }

    pub(crate) fn leave(&mut self, feed: &str, token: &str) -> Result<()> {
        if self.contains(feed, token) {
            ensure!(
                self.reset.is_none(),
                "storage dataset checkpoint reset is incomplete"
            );
            let member = self.members.remove(feed).unwrap();
            self.retired.insert(member.token, member.schemas);
        }
        Ok(())
    }

    pub(super) fn begin_reset(
        &mut self,
        feed: &str,
        identity: &str,
        ts: u64,
        token: &str,
    ) -> Result<()> {
        self.check_reset(feed, identity)?;
        let member = self
            .members
            .get_mut(feed)
            .filter(|m| m.token == identity)
            .context("storage membership was retired or replaced")?;
        if let Some(reset) = &self.reset {
            ensure!(
                reset.token == token && reset.at == ts,
                "a different storage reset is incomplete"
            );
        } else {
            member.delivered = ts;
            self.offered = ts;
            self.reset = Some(Reset {
                token: token.into(),
                at: ts,
            });
        }
        Ok(())
    }

    pub(super) fn check_reset(&self, feed: &str, token: &str) -> Result<()> {
        if self.contains(feed, token) {
            ensure!(
                self.members.len() == 1 && self.retired.is_empty() && self.pending.is_empty(),
                "a shared storage dataset cannot rewind one member"
            );
        }
        Ok(())
    }

    pub(super) fn finish_reset(&mut self, token: &str) -> Result<()> {
        if let Some(reset) = &self.reset {
            ensure!(
                reset.token == token,
                "a different storage reset is incomplete"
            );
            self.resume_token = Some(token.into());
            self.reset = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "7:managed:controller:a";
    const B: &str = "7:managed:controller:b";
    const C: &str = "7:managed:controller:c";

    fn scope(schema: &str, start: u64) -> Scope {
        Scope::new(
            &crate::filter::Spec {
                rules: vec![format!("{schema}.*"), "!ignored.*".into()],
                case_sensitive: false,
            },
            start,
        )
        .unwrap()
    }

    fn initial() -> (Owner, State) {
        let owner = Owner {
            version: 1,
            feed: A.into(),
            dataset: "a".into(),
        };
        let state = State::new(&owner, "csv", &scope("Alpha", 10), None);
        (owner, state)
    }

    #[test]
    fn startup_reconciliation_preserves_concurrent_peer_reservations() {
        let (owner, mut state) = initial();
        state
            .reserve(&owner, B, &scope("Beta", 10), 2, "b")
            .unwrap();
        state
            .reserve(&owner, C, &scope("Gamma", 10), 2, "c")
            .unwrap();
        state
            .reconcile_reservations(&owner, A, 2, true, |_, _, _| false)
            .unwrap();
        assert_eq!(state.pending.len(), 2);
        state
            .reconcile_reservations(&owner, A, 3, true, |feed, nonce, _| {
                feed == B && nonce == "b"
            })
            .unwrap();
        assert_eq!(
            state.pending.keys().map(String::as_str).collect::<Vec<_>>(),
            [B]
        );
    }

    #[test]
    fn storage_scope_replacement_keeps_watermarks_and_fences_the_previous_token() {
        let (owner, mut state) = initial();
        state.offer(A, "a", 30).unwrap();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        let change = state
            .plan_scope_change(&owner, A, Some("a"), (&before, &after), "new", 2)
            .unwrap();
        state.apply_scope_change(&owner, A, &change, 2).unwrap();
        assert_eq!(state.offered, 30);
        assert_eq!(
            state.admit(&owner, "csv", A, "new", Some(&after)).unwrap(),
            30
        );
        let snapshot = state.clone();
        assert!(state.offer(A, "a", 90).is_err());
        assert!(state.admit(&owner, "csv", A, "a", Some(&before)).is_err());
        assert!(state == snapshot);
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        reopened.apply_scope_change(&owner, A, &change, 2).unwrap();
        assert!(reopened == snapshot);
        // Rotating this same member's identity is not another retired feed.
        assert!(reopened.check_reset(A, "new").is_ok());
        reopened.leave(A, "new").unwrap();
        assert!(reopened
            .admit(&owner, "csv", A, "a", Some(&before))
            .is_err());
    }

    #[test]
    fn storage_scope_replacement_refuses_peers_pending_work_and_wrong_baselines() {
        let (owner, state) = initial();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        assert!(state
            .plan_scope_change(&owner, A, Some("wrong"), (&before, &after), "new", 2)
            .is_err());
        assert!(state
            .plan_scope_change(&owner, A, Some("a"), (&after, &after), "new", 2)
            .is_err());
        let change = state
            .plan_scope_change(&owner, A, Some("a"), (&before, &after), "new", 2)
            .unwrap();
        for admitted in [true, false] {
            let mut occupied = state.clone();
            if admitted {
                occupied
                    .admit(&owner, "csv", B, "b", Some(&scope("Beta", 11)))
                    .unwrap();
            } else {
                occupied
                    .reserve(&owner, B, &scope("Beta", 11), 2, "reserved")
                    .unwrap();
            }
            let snapshot = occupied.clone();
            assert!(occupied
                .plan_scope_change(&owner, A, Some("a"), (&before, &after), "new", 2)
                .is_err());
            assert!(occupied.apply_scope_change(&owner, A, &change, 2).is_err());
            assert!(occupied == snapshot);
        }
    }

    #[test]
    fn storage_pending_scope_replacement_retains_reservation_and_its_watermark_pin() {
        let (owner, mut state) = initial();
        let before = scope("Beta", 20);
        let after = scope("Gamma", 20);
        state.reserve(&owner, B, &before, 2, "nonce").unwrap();
        assert_eq!(state.offer(A, "a", 50).unwrap().0, 20);
        let change = state
            .plan_scope_change(&owner, B, None, (&before, &after), "unused", 2)
            .unwrap();
        state.apply_scope_change(&owner, B, &change, 2).unwrap();
        let snapshot = state.clone();
        state.apply_scope_change(&owner, B, &change, 2).unwrap();
        assert!(state == snapshot);
        assert!(state.admit(&owner, "csv", B, "b", Some(&before)).is_err());
        assert_eq!(state.offered, 20);
        assert_eq!(state.pending[B].nonce, "nonce");
        state.admit(&owner, "csv", B, "b", Some(&after)).unwrap();
        assert_eq!(state.offer(B, "b", 25).unwrap().0, 25);
    }

    #[test]
    fn storage_scope_replacement_rejects_old_coordinators_and_start_ts_changes() {
        let (owner, mut state) = initial();
        let before = scope("Alpha", 10);
        let after = scope("Gamma", 10);
        assert!(state
            .plan_scope_change(
                &owner,
                A,
                Some("a"),
                (&before, &scope("Gamma", 11)),
                "new",
                2
            )
            .is_err());
        let change = state
            .plan_scope_change(&owner, A, Some("a"), (&before, &after), "new", 2)
            .unwrap();
        state.apply_scope_change(&owner, A, &change, 3).unwrap();
        let snapshot = state.clone();
        assert!(state.apply_scope_change(&owner, A, &change, 2).is_err());
        assert!(state == snapshot);
    }

    #[test]
    fn minimum_watermark_survives_reopening_with_a_paused_member() {
        let (owner, mut state) = initial();
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 11)))
            .unwrap();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (11, None));
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(reopened.admit(&owner, "csv", A, "a", None).unwrap(), 20);
        assert_eq!(reopened.admit(&owner, "csv", B, "b", None).unwrap(), 11);
        assert_eq!(reopened.offer(A, "a", 22).unwrap(), (11, None));
        assert_eq!(reopened.offer(B, "b", 19).unwrap(), (19, None));
        assert_eq!(reopened.offer(B, "b", 18).unwrap(), (19, None));
        assert_eq!(reopened.offer(B, "b", 23).unwrap(), (22, None));
    }

    #[test]
    fn a_reserved_start_holds_publication_until_the_committed_member_opens() {
        let (owner, mut state) = initial();
        let beta = scope("Beta", 12);
        state.reserve(&owner, B, &beta, 7, "create-b").unwrap();
        assert_eq!(state.offer(A, "a", 40).unwrap(), (12, None));
        state
            .reserve(&owner, C, &scope("beta", 14), 7, "create-c")
            .unwrap();
        assert_eq!(state.offer(A, "a", 41).unwrap(), (12, None));
        state.cancel(C, "create-c", 7);
        assert!(state.begin_reset(A, "a", 10, "reset").is_err());

        let mut recovered: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        recovered
            .reconcile(&owner, A, 8, |feed, nonce, candidate| {
                feed == B && nonce == "create-b" && candidate == &beta
            })
            .unwrap();
        assert_eq!(recovered.offer(A, "a", 41).unwrap(), (12, None));
        assert_eq!(
            recovered.admit(&owner, "csv", B, "b", Some(&beta)).unwrap(),
            12
        );
        assert!(recovered.pending.is_empty());
        assert_eq!(recovered.offer(B, "b", 25).unwrap(), (25, None));
    }

    #[test]
    fn obsolete_admissions_cannot_hold_publication_after_coordinator_recovery() {
        let (owner, mut state) = initial();
        let beta = scope("Beta", 12);
        state.reserve(&owner, B, &beta, 7, "first").unwrap();
        state.reserve(&owner, B, &beta, 7, "retry").unwrap();
        state.cancel(B, "first", 7);
        assert_eq!(state.offer(A, "a", 20).unwrap(), (12, None));
        state.reconcile(&owner, A, 8, |_, _, _| false).unwrap();
        assert_eq!(state.offer(A, "a", 21).unwrap(), (21, None));
        assert!(state
            .reserve(&owner, B, &scope("Beta", 22), 7, "stale")
            .is_err());
        let before_historical = state.clone();
        assert!(state
            .reserve(&owner, B, &beta, 8, "historical")
            .unwrap_err()
            .is::<StartBeforeWatermark>());
        assert!(
            state == before_historical,
            "failed historical reservation changed membership"
        );
        // Persisting a feed with an old requested start grants no write access.
        // Startup still rejects admission without creating a member or holding
        // the existing stream's publication frontier.
        assert!(state
            .admit(&owner, "csv", B, "historical", Some(&beta))
            .unwrap_err()
            .is::<StartBeforeWatermark>());
        assert!(
            state == before_historical,
            "failed historical admission changed membership"
        );
        assert_eq!(state.offer(A, "a", 22).unwrap(), (22, None));
        state
            .reserve(&owner, B, &scope("Beta", 22), 8, "fresh")
            .unwrap();
        state.cancel(B, "fresh", 7);
        assert_eq!(state.offer(A, "a", 25).unwrap(), (22, None));
        state.cancel(B, "fresh", 8);
        assert_eq!(state.offer(A, "a", 25).unwrap(), (25, None));
    }

    #[test]
    fn admission_checks_the_offered_watermark_format_and_controller() {
        let (owner, mut state) = initial();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 19)))
            .is_err());
        state
            .admit(&owner, "csv", C, "c", Some(&scope("ALPHA", 20)))
            .unwrap();
        assert!(state
            .admit(&owner, "canal-json", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        assert!(state
            .admit(
                &owner,
                "csv",
                "8:managed:controller:b",
                "b",
                Some(&scope("Beta", 20))
            )
            .is_err());
        assert!(state
            .admit(
                &owner,
                "csv",
                "7:managed:other:b",
                "b",
                Some(&scope("Beta", 20))
            )
            .is_err());
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .unwrap();
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Gamma", 20)))
            .is_err());
    }

    #[test]
    fn retirement_unblocks_other_members_and_fences_stale_writers() {
        let (owner, mut state) = initial();
        state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 15)))
            .unwrap();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (15, None));
        state.leave(B, "b").unwrap();
        state.leave(B, "b").unwrap();
        assert!(state.offer(B, "b", 25).is_err());
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Gamma", 20)))
            .is_err());
        state
            .admit(&owner, "csv", B, "new-b", Some(&scope("Beta", 20)))
            .unwrap();
        assert!(state.offer(B, "b", 25).is_err());
        state
            .admit(&owner, "csv", C, "c", Some(&scope("Gamma", 20)))
            .unwrap();
        state.leave(A, "a").unwrap();
        state.leave(B, "new-b").unwrap();
        state.leave(C, "c").unwrap();
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        assert!(state
            .admit(&owner, "csv", B, "fresh-b", Some(&scope("Beta", 19)))
            .is_err());
        state
            .admit(&owner, "csv", B, "fresh-b", Some(&scope("Beta", 20)))
            .unwrap();
        assert_eq!(state.offer(B, "fresh-b", 30).unwrap(), (30, None));
    }

    #[test]
    fn wildcard_member_scope_survives_reopening_and_rejects_a_changed_filter() {
        let (owner, mut state) = initial();
        let old = serde_json::to_value(&state).unwrap();
        assert!(old["members"][A].get("filter").is_none());
        state = serde_json::from_value(old).unwrap();
        let wildcard = scope("*", 12);
        assert!(wildcard.schemas.is_empty() && wildcard.filter.is_some());
        state.admit(&owner, "csv", B, "b", Some(&wildcard)).unwrap();
        assert_eq!(state.offer(A, "a", 30).unwrap(), (12, None));
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(reopened.admit(&owner, "csv", B, "b", None).unwrap(), 12);
        assert_eq!(
            reopened
                .admit(&owner, "csv", B, "b", Some(&wildcard))
                .unwrap(),
            12
        );
        let mut changed = wildcard;
        changed.filter.as_mut().unwrap().case_sensitive = true;
        assert!(reopened
            .admit(&owner, "csv", B, "b", Some(&changed))
            .is_err());
        assert_eq!(reopened.offer(B, "b", 25).unwrap(), (25, None));
        reopened.leave(B, "b").unwrap();
        assert_eq!(reopened.offer(A, "a", 30).unwrap(), (30, None));
        assert!(reopened.offer(B, "b", 40).is_err());
    }

    #[test]
    fn explicit_reset_is_recoverable_for_a_single_member() {
        let (owner, mut state) = initial();
        assert_eq!(state.offer(A, "a", 20).unwrap(), (20, None));
        state.begin_reset(A, "a", 15, "reset").unwrap();
        assert!(state.offer(A, "a", 21).is_err());
        assert!(state
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 20)))
            .is_err());
        let mut reopened: State =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        reopened.admit(&owner, "csv", A, "a", None).unwrap();
        assert!(reopened.begin_reset(A, "a", 16, "reset").is_err());
        reopened.begin_reset(A, "a", 15, "reset").unwrap();
        reopened.finish_reset("reset").unwrap();
        assert_eq!(
            reopened.offer(A, "a", 16).unwrap(),
            (16, Some("reset".into()))
        );
        reopened
            .admit(&owner, "csv", B, "b", Some(&scope("Beta", 16)))
            .unwrap();
        assert!(reopened.begin_reset(A, "a", 15, "new").is_err());
    }
}
