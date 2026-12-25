//! Durable logical source placement. A single feed revision changes atomically;
//! subscription watermarks and sink checkpoints remain separate authorities.
use super::*;
use serde::{Deserialize, Serialize};

pub(crate) fn key(feed: &str) -> String {
    format!("{feed}/source-spans")
}

// Ordered MQ topology cannot open the next set of Source subscriptions
// until the current generation has produced a new acknowledged raw prefix.
// A ready record is evidence of progress only, never a delivery checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ready {
    parent: u64,
    layout: u64,
    source_start: u64,
    checkpoint: u64,
}

fn ready_key(feed: &str) -> String {
    format!("{feed}/mq-source-ready")
}

impl Ready {
    fn matches(&self, layout: u64, parent: u64) -> bool {
        self.layout == layout && self.parent == parent && self.checkpoint > self.source_start
    }
}

pub(crate) async fn mq_ready(
    authority: &crate::presence::Authority,
    feed: &str,
    layout: u64,
    parent: u64,
) -> Result<bool> {
    if layout == 0 {
        return Ok(true);
    }
    let Some((value, _)) = authority.assignment(&ready_key(feed)).await? else {
        return Ok(false);
    };
    Ok(serde_json::from_slice::<Ready>(&value)?.matches(layout, parent))
}

// Manual operators may also retire an ordered layout at a durable DDL
// boundary. Its preceding DML is acknowledged, but the DDL itself is not:
// the new owner must replay the intent before it may advance the checkpoint.
// Keep this separate from the normal readiness record so adaptive scheduling
// still requires fresh Source and sink progress.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DdlBoundary {
    parent: u64,
    layout: u64,
    barrier: u64,
    ts: u64,
}

fn ddl_boundary_key(feed: &str) -> String {
    format!("{feed}/mq-source-ddl-boundary")
}

pub(crate) async fn mq_manual_ready(
    authority: &crate::presence::Authority,
    feed: &str,
    layout: u64,
    parent: u64,
) -> Result<bool> {
    if mq_ready(authority, feed, layout, parent).await? {
        return Ok(true);
    }
    let Some((bytes, _)) = authority.assignment(&ddl_boundary_key(feed)).await? else {
        return Ok(false);
    };
    let record: DdlBoundary = serde_json::from_slice(&bytes)?;
    let barrier = authority
        .assignment(&crate::dispatcher::barrier(feed))
        .await?;
    Ok(record.parent == parent
        && record.layout == layout
        && record.ts > 1
        && !barrier.as_ref().is_some_and(|(value, _)| value == b"true")
        && record.barrier == barrier.map_or(0, |(_, revision)| revision))
}

/// Called only after the ordered DDL intent and its preceding DML are durable,
/// and the exact range participants have acknowledged their block. This
/// authority belongs to the DDL dispatcher, not necessarily the maintainer.
pub(crate) async fn acknowledge_mq_ddl_boundary(
    authority: &crate::presence::Authority,
    feed: &str,
    parent: u64,
    layout: u64,
    ts: u64,
) -> Result<()> {
    ensure!(
        parent > authority.coordinator_epoch && layout > 0 && ts > 1,
        "invalid MQ DDL boundary"
    );
    if mq_ready(authority, feed, layout, parent).await? {
        return Ok(());
    }
    let barrier_key = crate::dispatcher::barrier(feed);
    let barrier = authority.assignment(&barrier_key).await?;
    ensure!(
        !barrier.as_ref().is_some_and(|(value, _)| value == b"true"),
        "MQ DDL routing is draining"
    );
    let barrier = barrier.map_or(0, |(_, revision)| revision);
    let pending_key = crate::dispatcher::topology::key(feed);
    let (pending, pending_revision) = crate::dispatcher::topology::load(authority, feed).await?;
    ensure!(
        pending.transitions.is_empty(),
        "MQ DDL topology is draining"
    );
    let bound = authority
        .bind_assignments(&[
            (feed.to_owned(), parent),
            (key(feed), layout),
            (barrier_key, barrier),
            (pending_key, pending_revision),
        ])
        .await?;
    let record = DdlBoundary {
        parent,
        layout,
        barrier,
        ts,
    };
    bound
        .assign(
            &ddl_boundary_key(feed),
            serde_json::to_vec(&record)?,
            &authority.capture_id,
        )
        .await?;
    log::debug!(
        "MQ manual topology DDL boundary feed={feed} layout={layout} parent={parent} ts={ts}"
    );
    Ok(())
}

pub(crate) async fn acknowledge_mq_layout(
    authority: &crate::presence::Authority,
    feed: &str,
    layout: u64,
    source_start: u64,
    checkpoint: u64,
) -> Result<bool> {
    authority.check().await?;
    if mq_ready(authority, feed, layout, authority.epoch).await? {
        return Ok(true);
    }
    if checkpoint <= source_start {
        return Ok(false);
    }
    let key = key(feed);
    let Some(mut admission) = authority.try_admit(&key).await? else {
        return Ok(false);
    };
    if Plan::load(&admission.authority, feed).await?.1 != layout
        || crate::dispatcher::topology::waiting(&admission.authority, feed).await?
    {
        admission.close().await;
        return Ok(false);
    }
    let bound = admission.authority.bind_assignment(&key, layout).await?;
    let ready = Ready {
        parent: authority.epoch,
        layout,
        source_start,
        checkpoint,
    };
    bound
        .assign(
            &ready_key(feed),
            serde_json::to_vec(&ready)?,
            &authority.capture_id,
        )
        .await?;
    admission.close().await;
    log::debug!("MQ Source layout ready feed={feed} layout={layout} source_start={source_start} checkpoint={checkpoint}");
    Ok(true)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RedoCreate {
    parent: u64,
    ancestors: Vec<u64>,
    previous: u64,
}

pub(super) fn redo_create_marker(feed: &str) -> String {
    format!("{feed}/redo-source-create-compatibility")
}

/// A marker is valid only at the exact mod revision of its atomically
/// committed layout. Every non-additive update, including ABA, invalidates it.
pub(crate) async fn redo_source_compatible(
    authority: &crate::presence::Authority,
    feed: &str,
    parent: u64,
    old: u64,
    current: u64,
) -> Result<bool> {
    if !feed.contains(":redo:") || parent == 0 || old >= current {
        return Ok(false);
    }
    let record = authority.assignment(&redo_create_marker(feed)).await?;
    redo_source_compatible_record(feed, parent, old, current, record)
}

pub(super) fn redo_source_compatible_record(
    feed: &str,
    parent: u64,
    old: u64,
    current: u64,
    record: crate::presence::AssignmentRecord,
) -> Result<bool> {
    if !feed.contains(":redo:") || parent == 0 || old >= current {
        return Ok(false);
    }
    let Some((bytes, revision)) = record else {
        return Ok(false);
    };
    if revision != current {
        return Ok(false);
    }
    let marker: RedoCreate = serde_json::from_slice(&bytes)?;
    Ok(marker.parent == parent
        && marker.ancestors.binary_search(&old).is_ok()
        && marker.previous < current)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Replica {
    pub id: String,
    pub capture: String,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Layout {
    pub physical: Vec<i64>,
    pub spans: Vec<Replica>,
}

impl Layout {
    pub(crate) fn validate(&self, table: &Table) -> Result<()> {
        ensure!(
            self.physical == table.physical,
            "logical span physical catalog changed"
        );
        ensure!(!self.spans.is_empty(), "empty logical span layout");
        let mut ids = BTreeSet::new();
        for replica in &self.spans {
            ensure!(
                !replica.id.is_empty() && ids.insert(&replica.id) && !replica.capture.is_empty(),
                "invalid or duplicate logical span identity"
            );
            replica.span.validate(&[table])?;
        }
        for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
            let mut spans = self
                .spans
                .iter()
                .filter(|r| r.span.table_id == *id)
                .collect::<Vec<_>>();
            spans.sort_unstable_by(|a, b| a.span.start.cmp(&b.span.start));
            ensure!(
                spans.first().is_some_and(|r| r.span.start == start)
                    && spans.last().is_some_and(|r| r.span.end == end)
                    && spans.windows(2).all(|w| w[0].span.end == w[1].span.start),
                "logical spans must cover each physical table exactly once"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    pub tables: BTreeMap<i64, Layout>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub merges: BTreeMap<String, Vec<Replica>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Assignment {
    pub table: i64,
    pub revision: u64,
    pub replica: String,
}

impl Plan {
    pub(crate) fn layout(&self, table: &Table) -> Option<&Layout> {
        self.tables
            .get(&table.id)
            .filter(|layout| layout.physical == table.physical)
    }

    pub(crate) async fn initialize_regions(
        &mut self,
        pd: &mut Pd,
        tables: &[&Table],
        captures: &[(String, String)],
        split: &regions::Split,
    ) -> Result<bool> {
        ensure!(!captures.is_empty(), "no logical span targets");
        let mut changed = false;
        let mut next_capture = 0;
        for table in tables
            .iter()
            .filter(|t| t.present() && !(t.db == "mysql" && t.name == "tidb_ddl_job"))
        {
            if self
                .tables
                .get(&table.id)
                .is_some_and(|layout| layout.physical == table.physical)
                || !regions::splittable(table, Some(split))?
            {
                continue;
            }
            let mut spans = Vec::new();
            for (physical, (start, end)) in table.physical.iter().zip(table.spans()) {
                let whole = Span {
                    table_id: *physical,
                    start,
                    end,
                };
                for span in split.split(pd, &whole).await? {
                    spans.push(Replica {
                        id: uuid::Uuid::new_v4().to_string(),
                        capture: captures[next_capture % captures.len()].0.clone(),
                        span,
                    });
                    next_capture += 1;
                }
            }
            // Retain whole ranges too: the adaptive scheduler needs their
            // identity and traffic when a small table gains more Regions.
            if !spans.is_empty() {
                let layout = Layout {
                    physical: table.physical.clone(),
                    spans,
                };
                layout.validate(table)?;
                self.tables.insert(table.id, layout);
                changed = true;
            }
        }
        Ok(changed)
    }

    pub(crate) async fn load(
        authority: &crate::presence::Authority,
        feed: &str,
    ) -> Result<(Self, u64)> {
        match authority.assignment(&key(feed)).await? {
            Some((bytes, revision)) => Ok((serde_json::from_slice(&bytes)?, revision)),
            None => Ok((Self::default(), 0)),
        }
    }

    pub(crate) async fn commit(
        &self,
        authority: &crate::presence::Authority,
        feed: &str,
        revision: u64,
    ) -> Result<u64> {
        // Absence is also compared. Concurrent topology operations must reload
        // instead of silently overwriting one another or resurrecting a feed.
        let bound = authority.bind_assignment(&key(feed), revision).await?;
        Ok(bound
            .assign(&key(feed), self.encoded()?, &authority.capture_id)
            .await?
            .epoch)
    }

    /// Only a whole-table CREATE may keep existing redo Source subscriptions.
    /// The marker and layout are written in one CAS. Any ordinary topology
    /// commit changes the layout's mod revision without changing the marker,
    /// so even a move away and back cannot resurrect the old Source stream.
    pub(crate) async fn commit_redo_create(
        &self,
        authority: &crate::presence::Authority,
        feed: &str,
        previous: &Plan,
        revision: u64,
        parent_epoch: u64,
    ) -> Result<u64> {
        ensure!(
            parent_epoch > 0
                && parent_epoch <= authority.epoch
                && feed.contains(":redo:")
                && self.strictly_adds(previous),
            "not an additive redo Source layout"
        );
        let bound = authority.bind_assignment(&key(feed), revision).await?;
        let (actual, observed) = Self::load(&bound, feed).await?;
        ensure!(
            observed == revision && &actual == previous,
            "redo CREATE predecessor changed"
        );
        let marker = redo_create_marker(feed);
        let saved = bound.assignment(&marker).await?;
        let mut ancestors = match saved {
            Some((bytes, marker_revision)) if marker_revision == revision => {
                let old: RedoCreate = serde_json::from_slice(&bytes)?;
                if old.parent == parent_epoch {
                    ensure!(
                        old.previous < revision
                            && old.ancestors.last() == Some(&old.previous)
                            && old.ancestors.windows(2).all(|w| w[0] < w[1]),
                        "invalid redo CREATE ancestry"
                    );
                    old.ancestors
                } else {
                    Vec::new()
                }
            }
            _ => Vec::new(),
        };
        // Exact ancestry, not a numeric revision interval; retire very old
        // compatibility after 1024 CREATEs to keep PD metadata bounded.
        if ancestors.len() >= 1024 {
            ancestors.remove(0);
        }
        ancestors.push(revision);
        let children = crate::presence::Authority::assign_many(
            &[
                (bound.clone(), key(feed), self.encoded()?),
                (
                    bound,
                    marker,
                    serde_json::to_vec(&RedoCreate {
                        parent: parent_epoch,
                        ancestors,
                        previous: revision,
                    })?,
                ),
            ],
            &authority.capture_id,
        )
        .await?;
        ensure!(
            children.len() == 2 && children[0].epoch == children[1].epoch,
            "redo CREATE layout and compatibility marker did not commit together"
        );
        Ok(children[0].epoch)
    }

    pub(crate) fn strictly_adds(&self, previous: &Plan) -> bool {
        self.tables.len() > previous.tables.len()
            && self.merges.is_empty()
            && previous.merges.is_empty()
            && self.tables.values().all(|layout| layout.spans.len() == 1)
            && previous
                .tables
                .iter()
                .all(|(table, layout)| self.tables.get(table) == Some(layout))
    }

    pub(crate) fn encoded(&self) -> Result<Vec<u8>> {
        let active = self
            .tables
            .iter()
            .flat_map(|(table, layout)| {
                layout
                    .spans
                    .iter()
                    .map(move |r| crate::span_sink::identity(*table, &r.id, &r.span))
            })
            .collect::<BTreeSet<_>>();
        let mut saved = self.clone();
        saved.merges.retain(|id, _| active.contains(id));
        Ok(serde_json::to_vec(&saved)?)
    }

    pub(crate) fn active(
        &mut self,
        tables: &[&Table],
        captures: &[(String, String)],
    ) -> Result<(BTreeMap<i64, Layout>, bool)> {
        ensure!(!captures.is_empty(), "no logical span targets");
        let mut changed = false;
        let mut selected = BTreeMap::new();
        for table in tables {
            let Some(layout) = self.tables.get_mut(&table.id) else {
                continue;
            };
            // Truncate and partition DDL can replace physical IDs. Old ranges
            // must never be subscribed against the new physical catalog.
            if layout.physical != table.physical {
                continue;
            }
            layout.validate(table)?;
            for replica in &mut layout.spans {
                if !captures
                    .iter()
                    .any(|(capture, _)| *capture == replica.capture)
                {
                    use sha2::{Digest, Sha256};
                    let hash = Sha256::digest(replica.id.as_bytes());
                    let index =
                        u64::from_be_bytes(hash[..8].try_into().unwrap()) % captures.len() as u64;
                    replica.capture = captures[index as usize].0.clone();
                    changed = true;
                }
            }
            selected.insert(table.id, layout.clone());
        }
        Ok((selected, changed))
    }

    pub(crate) fn verify(
        &self,
        assignment: &Assignment,
        span: Option<&Span>,
        capture: &str,
    ) -> Result<()> {
        ensure!(assignment.revision > 0, "invalid logical span revision");
        ensure!(
            self.tables
                .get(&assignment.table)
                .is_some_and(
                    |layout| layout.spans.iter().any(|r| r.id == assignment.replica
                        && r.capture == capture
                        && Some(&r.span) == span)
                ),
            "logical source span is not assigned to this capture or range"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Table, Layout) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
        let replicas = vec![
            Replica {
                id: "left".into(),
                capture: "a".into(),
                span: Span {
                    table_id: table.physical[0],
                    start,
                    end: middle.clone(),
                },
            },
            Replica {
                id: "right".into(),
                capture: "b".into(),
                span: Span {
                    table_id: table.physical[0],
                    start: middle,
                    end,
                },
            },
        ];
        let layout = Layout {
            physical: table.physical.clone(),
            spans: replicas,
        };
        (table, layout)
    }

    #[test]
    fn layouts_require_exact_coverage_and_unique_replica_identities() {
        let (table, good) = fixture();
        good.validate(&table).unwrap();
        let mut reversed = good.clone();
        reversed.spans.reverse();
        reversed.validate(&table).unwrap();
        let mut invalid = vec![];
        let mut bad = good.clone();
        bad.spans.pop();
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[0].span.end.push(0);
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[1].span.start.push(0);
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[1].id = bad.spans[0].id.clone();
        invalid.push(bad);
        let mut bad = good.clone();
        bad.physical.clear();
        invalid.push(bad);
        for bad in invalid {
            assert!(bad.validate(&table).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn failover_retargets_only_missing_captures_and_stale_physical_layouts_are_ignored() {
        let (mut table, layout) = fixture();
        let original = layout.spans[0].clone();
        let mut plan = Plan {
            tables: BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        };
        let captures = vec![("a".into(), "addr-a".into()), ("c".into(), "addr-c".into())];
        let (active, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(changed);
        assert_eq!(active[&table.id].spans[0], original);
        assert!(active[&table.id]
            .spans
            .iter()
            .all(|r| captures.iter().any(|(c, _)| *c == r.capture)));
        let (_, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(!changed);
        let replica = &active[&table.id].spans[1];
        let mut assignment = Assignment {
            table: table.id,
            revision: 3,
            replica: replica.id.clone(),
        };
        plan.verify(&assignment, Some(&replica.span), &replica.capture)
            .unwrap();
        assert!(plan
            .verify(&assignment, Some(&replica.span), "missing")
            .is_err());
        assert!(plan
            .verify(&assignment, Some(&original.span), &replica.capture)
            .is_err());
        assignment.revision = 0;
        assert!(plan
            .verify(&assignment, Some(&replica.span), &replica.capture)
            .is_err());
        table.physical[0] += 1;
        assert!(plan.layout(&table).is_none());
        let (active, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(active.is_empty() && !changed);
    }
}

#[cfg(test)]
mod mq_ready_tests {
    use super::*;

    #[test]
    fn mq_ready_is_exact_to_layout_parent_and_new_source_progress() {
        let mut record = Ready {
            parent: 77,
            layout: 91,
            source_start: 100,
            checkpoint: 100,
        };
        assert!(!record.matches(91, 77));
        record.checkpoint = 101;
        assert!(record.matches(91, 77));
        assert!(!record.matches(92, 77));
        assert!(!record.matches(91, 78));
        record.checkpoint = 99;
        assert!(!record.matches(91, 77));
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_mq_manual_ddl_boundary_is_not_adaptive_progress() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("mq-ddl-boundary-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = "mq-ddl-boundary-feed";
        let parent = root
            .assign(feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let plan = Plan::default();
        let r1 = plan.commit(&root, feed, 0).await.unwrap();
        let barrier = crate::dispatcher::barrier(feed);
        let route = parent.bind_assignment(&barrier, 0).await.unwrap();
        let writer = route
            .assign(&format!("{feed}/ddl"), b"writer".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
            .await
            .unwrap();
        assert!(mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        assert!(!mq_ready(&root, feed, r1, parent.epoch).await.unwrap());
        // Same-layout routing change invalidates the boundary and old writer.
        root.assign(&barrier, b"true".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        let b2 = root
            .assign(&barrier, b"false".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
                .await
                .is_err()
        );
        let r2 = plan.commit(&root, feed, r1).await.unwrap();
        let route = parent.bind_assignment(&barrier, b2.epoch).await.unwrap();
        let writer = route
            .assign(
                &format!("{feed}/ddl"),
                b"writer2".to_vec(),
                &root.capture_id,
            )
            .await
            .unwrap();
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
                .await
                .is_err()
        );
        acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r2, 100)
            .await
            .unwrap();
        assert!(mq_manual_ready(&root, feed, r2, parent.epoch)
            .await
            .unwrap());
        assert!(!mq_ready(&root, feed, r2, parent.epoch).await.unwrap());
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        let next = root
            .assign(feed, b"replacement".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r2, next.epoch).await.unwrap());
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r2, 100)
                .await
                .is_err()
        );
        presence.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_mq_layout_readiness_fences_old_layout_and_maintainer() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("mq-layout-ready-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = "mq-layout-ready-feed";
        let first = root
            .assign(feed, b"first".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let plan = Plan::default();
        let r1 = plan.commit(&root, feed, 0).await.unwrap();
        assert!(!mq_ready(&root, feed, r1, first.epoch).await.unwrap());
        assert!(!acknowledge_mq_layout(&first, feed, r1, 100, 100)
            .await
            .unwrap());
        assert!(acknowledge_mq_layout(&first, feed, r1, 100, 101)
            .await
            .unwrap());
        assert!(mq_ready(&root, feed, r1, first.epoch).await.unwrap());
        let r2 = plan.commit(&root, feed, r1).await.unwrap();
        assert!(!mq_ready(&root, feed, r2, first.epoch).await.unwrap());
        // Cached raw rows at or below the replacement read start cannot
        // certify new Source progress.
        assert!(!acknowledge_mq_layout(&first, feed, r2, 200, 150)
            .await
            .unwrap());
        let second = root
            .assign(feed, b"second".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_ready(&root, feed, r1, second.epoch).await.unwrap());
        assert!(acknowledge_mq_layout(&first, feed, r2, 200, 201)
            .await
            .is_err());
        assert!(!mq_ready(&root, feed, r2, second.epoch).await.unwrap());
        assert!(acknowledge_mq_layout(&second, feed, r2, 200, 201)
            .await
            .unwrap());
        assert!(mq_ready(&root, feed, r2, second.epoch).await.unwrap());
        presence.close().await;
    }
}
