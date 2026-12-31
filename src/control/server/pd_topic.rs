//! Coordinate static broker topics without an auxiliary SQL service. Membership
//! changes share the manifest CAS. A writer can advance only its own boundary,
//! under the assignment lease, after its broker acknowledgements.
use super::Manifest;
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    mq::{topic_group, Spec},
    presence::{Authority, ManifestStore, Record},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

type Members = BTreeMap<String, u64>;

fn identity(cluster: u64, spec: &Spec) -> Option<String> {
    match spec {
        Spec::Kafka(k) => Some(format!("topic:{cluster}:kafka:{}", k.topic)),
        Spec::Pulsar(p) => Some(format!(
            "topic:{cluster}:pulsar:{}:{}",
            crate::pulsar::Pulsar::broker_key(p),
            p.topic
        )),
        _ => None,
    }
}

fn membership(manifest: &Manifest) -> Result<BTreeMap<String, Members>> {
    let mut groups = BTreeMap::<String, Members>::new();
    let cluster = manifest.binding.cluster_id;
    let mut topics = BTreeMap::<String, (Spec, bool, bool)>::new();
    for entry in manifest.feeds.values() {
        let Some(spec) = entry.mq() else { continue };
        let Some(id) = identity(cluster, &spec) else {
            continue;
        };
        let scoped = entry.resume.is_none() && entry.admission_scope().is_some();
        if let Some((first, pd, compatible)) = topics.get(&id) {
            if *pd || entry.pd_sink {
                let format = topic_group::shared_topic_format(first)?;
                ensure!(*pd && entry.pd_sink && *compatible && scoped
                        && topic_group::same_topic(first, &spec, true)
                        && format.is_some() && format == topic_group::shared_topic_format(&spec)?,
                        "[CDC:ErrInvalidReplicaConfig]shared PD topic requires the same broker, static routes and compatible resolved message format");
            }
        } else {
            topics.insert(id.clone(), (spec.clone(), entry.pd_sink, scoped));
        }
        if entry.pd_sink && topic_group::shared_topic_format(&spec)?.is_some() {
            let start = entry
                .checkpoint_override
                .or(entry.start_ts)
                .context("missing PD broker checkpoint")?;
            groups
                .entry(id)
                .or_default()
                .insert(entry.runtime_key(cluster, &manifest.controller_id), start);
        }
    }
    Ok(groups)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Frontier {
    delivered: Members,
}

impl Frontier {
    fn minimum(&self) -> Result<u64> {
        self.delivered
            .values()
            .copied()
            .min()
            .context("empty PD topic")
    }

    fn transition(mut self, old: &Members, new: &Members) -> Result<Self> {
        ensure!(
            self.delivered.keys().eq(old.keys()),
            "PD broker membership differs from manifest"
        );
        let floor = self.delivered.values().copied().min().unwrap_or(0);
        self.delivered.retain(|key, _| new.contains_key(key));
        for (key, start) in new {
            match old.get(key) {
                None => {
                    ensure!(*start >= floor,"[CDC:ErrInvalidReplicaConfig]new member starts before the shared topic watermark");
                    self.delivered.insert(key.clone(), *start);
                }
                Some(before) if before != start => {
                    ensure!(
                        old.len() == 1 && new.len() == 1,
                        "shared broker topic checkpoint cannot be reset independently"
                    );
                    self.delivered.insert(key.clone(), *start);
                }
                _ => {}
            }
        }
        Ok(self)
    }

    fn offer(&mut self, feed: &str, ts: u64) -> Result<u64> {
        let delivered = self
            .delivered
            .get_mut(feed)
            .context("PD topic membership retired")?;
        *delivered = (*delivered).max(ts);
        self.minimum()
    }
}

pub(super) async fn changes(
    shared: &ManifestStore,
    previous: &Manifest,
    next: &Manifest,
) -> Result<Vec<(Record, Option<Vec<u8>>)>> {
    if !previous
        .feeds
        .values()
        .chain(next.feeds.values())
        .any(|e| e.pd_sink && (e.kafka.is_some() || e.pulsar.is_some()))
    {
        return Ok(vec![]);
    }
    // A second reset to the same explicit TSO must discard the first
    // generation's high watermark, even though the baseline number is equal.
    let mut resets = BTreeSet::new();
    for (name, entry) in &next.feeds {
        if entry.pd_sink
            && entry.checkpoint_override.is_some()
            && previous
                .feeds
                .get(name)
                .is_some_and(|old| old.generation != entry.generation)
        {
            if let Some(id) = entry
                .mq()
                .and_then(|spec| identity(next.binding.cluster_id, &spec))
            {
                resets.insert(id);
            }
        }
    }
    let mut old = membership(previous)?;
    let mut new = membership(next)?;
    for key in old.keys() {
        new.entry(key.clone()).or_default();
    }
    let mut updates = vec![];
    for (id, members) in new {
        let before = old.remove(&id).unwrap_or_default();
        let reset = resets.contains(&id);
        if before == members && !reset {
            continue;
        }
        let key = ManifestStore::checkpoint_key(&next.binding.cdc_cluster_id, &id);
        let record = shared.read_record(key).await?;
        let updated = if members.is_empty() {
            None
        } else if reset {
            ensure!(
                members.len() == 1 && before.len() <= 1,
                "shared broker topic checkpoint cannot be reset independently"
            );
            Some(serde_json::to_vec(&Frontier { delivered: members })?)
        } else {
            let frontier = match &record.value {
                Some(data) => serde_json::from_slice::<Frontier>(data)?,
                None => {
                    ensure!(
                        before.is_empty(),
                        "existing PD topic lacks a durable watermark"
                    );
                    Frontier {
                        delivered: Members::new(),
                    }
                }
            };
            Some(serde_json::to_vec(
                &frontier.transition(&before, &members)?,
            )?)
        };
        updates.push((record, updated));
    }
    Ok(updates)
}

pub(crate) struct Topic {
    authority: Authority,
    identity: String,
}

impl Topic {
    pub(crate) fn new(authority: &Authority, cluster: u64, spec: &Spec) -> Result<Option<Self>> {
        let Some(identity) = identity(cluster, spec) else {
            return Ok(None);
        };
        Ok(topic_group::shared_topic_format(spec)?.map(|_| Self {
            authority: authority.clone(),
            identity,
        }))
    }

    pub(crate) async fn offer(&self, feed: &str, ts: u64) -> Result<u64> {
        let mut store = self.authority.checkpoint_store(&self.identity);
        for attempt in 0..24 {
            let saved = store.load().await?;
            // A single feed from an older manifest may predate PD topic state.
            let mut frontier = match &saved {
                Some(bytes) => serde_json::from_slice::<Frontier>(bytes)?,
                None => Frontier {
                    delivered: Members::from([(feed.to_owned(), ts)]),
                },
            };
            let result = frontier.offer(feed, ts)?;
            let request = store.prepare_records(&serde_json::to_vec(&frontier)?, vec![])?;
            if store.try_commit_prepared(request).await? {
                return Ok(result);
            }
            self.authority.check().await?;
            tokio::time::sleep(std::time::Duration::from_millis(1 + attempt)).await;
        }
        anyhow::bail!("concurrent PD topic updates did not settle")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn slow_member_limits_resolved_until_retired() {
        let first = Members::from([("fast".into(), 5)]);
        let mut f = Frontier {
            delivered: first.clone(),
        };
        assert_eq!(f.offer("fast", 10).unwrap(), 10);
        let both = Members::from([("fast".into(), 5), ("slow".into(), 11)]);
        let mut f = f.transition(&first, &both).unwrap();
        assert_eq!(f.offer("fast", 20).unwrap(), 11);
        assert_eq!(f.offer("slow", 15).unwrap(), 15);
        assert_eq!(f.offer("slow", 12).unwrap(), 15);
        let mut f = f.transition(&both, &first).unwrap();
        assert_eq!(f.minimum().unwrap(), 20);
        assert!(f.offer("slow", 21).is_err());
        assert!(f.transition(&first, &both).is_err());
    }
}
