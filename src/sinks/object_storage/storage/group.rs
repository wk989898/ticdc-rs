//! Persisted publication frontier for feeds writing to one storage dataset.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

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
        before: &Scope,
        after: &Scope,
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
#[path = "group/tests.rs"]
mod tests;
