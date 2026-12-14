//! PD has no compare-and-delete for service GC points. Never reuse the service
//! ID across owners or committed manifest snapshots: an accepted old TTL=0 RPC
//! may still execute after its caller times out or loses ownership.
use crate::presence::Authority;
use anyhow::{ensure, Context, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Fence {
    pub group: u64,
    pub owner: u64,
    pub revision: u64,
}
impl Fence {
    pub fn service(self, feed: &str) -> String {
        format!(
            "ticdc-rs:{feed}:owner:{:x}:{:x}:{:x}",
            self.group, self.owner, self.revision
        )
    }
    pub fn parse(service: &str) -> Option<(&str, Self)> {
        let (feed, numbers) = service.strip_prefix("ticdc-rs:")?.rsplit_once(":owner:")?;
        let mut parts = numbers.split(':');
        let mut number = || {
            let value = u64::from_str_radix(parts.next()?, 16).ok()?;
            (value > 0).then_some(value)
        };
        let fence = Self {
            group: number()?,
            owner: number()?,
            revision: number()?,
        };
        (parts.next().is_none() && !feed.is_empty()).then_some((feed, fence))
    }
    pub fn includes(self, other: Self, equal: bool) -> bool {
        self.group == other.group
            && ((other.owner, other.revision) < (self.owner, self.revision)
                || (equal && other == self))
    }
}

#[derive(Clone)]
pub(crate) struct Scope {
    pub authority: Authority,
    pub fence: Fence,
}
impl Scope {
    pub fn new(authority: &Authority, revision: Option<u64>) -> Result<Self> {
        let revision = revision.context("managed GC operation has no manifest revision")?;
        ensure!(
            revision > 0,
            "managed GC operation has no committed manifest"
        );
        Ok(Self {
            authority: authority.clone(),
            fence: Fence {
                group: authority.etcd_cluster,
                owner: authority.coordinator_epoch,
                revision,
            },
        })
    }
}

/// A protected managed parent supersedes its historical-read attempt points.
/// Children and redo feeds must never derive their parent's cleanup prefixes.
pub(crate) fn temporary_prefixes(feed: &str) -> Vec<String> {
    let parts = feed.split(':').collect::<Vec<_>>();
    if parts.len() != 4
        || parts[0].parse::<u64>().is_err()
        || parts[1] != "managed"
        || parts[2..].iter().any(|p| {
            p.is_empty()
                || !p
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        })
    {
        return vec![];
    }
    vec![
        format!("{}:creating:{}:{}:", parts[0], parts[2], parts[3]),
        format!("{feed}:resuming:"),
    ]
}

#[cfg(test)]
#[path = "gc_scope/tests.rs"]
mod tests;
