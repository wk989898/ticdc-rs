//! Durable topology intent is separate from the active subscription revision.
//! Retiring instances close before the layout/result/pending records commit.
use super::*;
use crate::source::layout::{Layout, Plan, Replica};
pub(crate) mod merge;

pub(crate) fn key(feed: &str) -> String {
    format!("{feed}/source-operators")
}
fn results_key(feed: &str) -> String {
    format!("{}/results", key(feed))
}
fn aborts_key(feed: &str) -> String {
    format!("{}/aborts", key(feed))
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Transition {
    id: String,
    table: i64,
    kind: String,
    // MQ changes Source geometry while retaining one ordered sink slot. It
    // must not create or retire independent SQL span delivery actors.
    #[serde(default)]
    source_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery: Option<DeliveryMove>,
    before: Option<Layout>,
    after: Option<Layout>,
    old: Vec<Replica>,
    merges: BTreeMap<String, Vec<Replica>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    abort: Option<Abort>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Abort {
    reason: String,
    restore: Option<Layout>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryMove {
    capture: String,
    address: String,
    revision: u64,
}
impl DeliveryMove {
    fn new(layout: &Layout, captures: &[(String, String)], revision: u64) -> Result<Self> {
        let capture = &layout
            .spans
            .first()
            .context("empty MQ move layout")?
            .capture;
        ensure!(
            layout
                .spans
                .iter()
                .all(|replica| replica.capture == *capture),
            "MQ table move must select one delivery capture"
        );
        let address = &captures
            .iter()
            .find(|(id, _)| id == capture)
            .context("MQ delivery target disappeared")?
            .1;
        Ok(Self {
            capture: capture.clone(),
            address: address.clone(),
            revision,
        })
    }
    fn encoded(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&Target {
            capture: self.capture.clone(),
            address: self.address.clone(),
        })?)
    }
}
impl Transition {
    fn log_source_operation(&self, event: &str, feed: &str, parent: u64) {
        if self.source_only {
            log::info!(
                "source topology {event} feed={feed} parent={parent} table={} kind={} operation={}",
                self.table,
                self.kind,
                self.id
            );
        }
    }

    fn retiring_registered(
        &self,
        feed: &str,
        captures: &[(String, String)],
    ) -> BTreeSet<(String, String)> {
        let mut retiring = self.retiring(feed);
        if self.before.is_none() && !self.source_only {
            // Implicit whole-table geometry has no published capture owner.
            // Its fallback hash can still name a registered drained node.
            // The routing fence is already installed: visit every registered
            // member for these exact roles and close each actual birth before
            // publishing the first explicit layout. Fresh eligibility must
            // not hide an old instance that still owes its close acknowledgement.
            retiring.extend(self.old.iter().flat_map(|old| {
                let role = format!(
                    "{}/span/{}",
                    slot(feed),
                    crate::span_sink::identity(self.table, &old.id, &old.span)
                );
                captures
                    .iter()
                    .map(move |(capture, _)| (capture.clone(), role.clone()))
            }));
        }
        retiring
    }

    fn retiring(&self, feed: &str) -> BTreeSet<(String, String)> {
        if self.source_only {
            return BTreeSet::new();
        }
        let mut retiring = self
            .old
            .iter()
            .filter(|old| {
                !self
                    .after
                    .as_ref()
                    .is_some_and(|next| next.spans.contains(old))
            })
            .map(|old| {
                (
                    old.capture.clone(),
                    format!(
                        "{}/span/{}",
                        slot(feed),
                        crate::span_sink::identity(self.table, &old.id, &old.span)
                    ),
                )
            })
            .collect::<BTreeSet<_>>();
        if self.abort.is_some() {
            // A cancelled merge drains its parents and provisional child
            // before the original ranges receive fresh delivery assignments.
            retiring.extend(
                self.after
                    .iter()
                    .flat_map(|layout| &layout.spans)
                    .filter(|child| !self.old.contains(child))
                    .map(|child| {
                        (
                            child.capture.clone(),
                            format!(
                                "{}/span/{}",
                                slot(feed),
                                crate::span_sink::identity(self.table, &child.id, &child.span)
                            ),
                        )
                    }),
            );
        }
        retiring
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pending {
    parent: u64,
    pub(crate) transitions: BTreeMap<i64, Transition>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    table: i64,
    id: String,
}
#[derive(Clone, Debug)]
pub(crate) struct Receipt {
    pub(crate) marker: (String, u64),
}

pub(crate) async fn load(authority: &Authority, feed: &str) -> Result<(Pending, u64)> {
    match authority.assignment(&key(feed)).await? {
        Some((bytes, revision)) => Ok((serde_json::from_slice(&bytes)?, revision)),
        None => Ok((Pending::default(), 0)),
    }
}
pub(crate) async fn waiting(authority: &Authority, feed: &str) -> Result<bool> {
    Ok(!load(authority, feed).await?.0.transitions.is_empty())
}

// The caller holds the existing per-feed layout admission. Every metadata
// write compares the active plan and pending set in the same transaction.
pub(crate) async fn stage(
    authority: &Authority,
    feed: &str,
    next: &Plan,
    revision: u64,
    fallbacks: &BTreeMap<i64, Layout>,
    kind: &str,
    source_only: bool,
) -> Result<Receipt> {
    stage_inner(
        authority,
        feed,
        next,
        revision,
        fallbacks,
        Stage::Layout { kind, source_only },
    )
    .await
}

pub(crate) async fn stage_move(
    authority: &Authority,
    feed: &str,
    next: &Plan,
    revision: u64,
    fallbacks: &BTreeMap<i64, Layout>,
    table: i64,
) -> Result<Receipt> {
    stage_inner(
        authority,
        feed,
        next,
        revision,
        fallbacks,
        Stage::Move(table),
    )
    .await
}

enum Stage<'a> {
    Layout { kind: &'a str, source_only: bool },
    Move(i64),
}

async fn stage_inner(
    authority: &Authority,
    feed: &str,
    next: &Plan,
    revision: u64,
    fallbacks: &BTreeMap<i64, Layout>,
    stage: Stage<'_>,
) -> Result<Receipt> {
    let (kind, source_only, delivery_move) = match stage {
        Stage::Layout { kind, source_only } => (kind, source_only, None),
        Stage::Move(table) => ("move", true, Some(table)),
    };
    ensure!(
        !source_only || next.merges.is_empty(),
        "ordered MQ topology cannot contain SQL merge delivery assignments"
    );
    let (current, actual) = Plan::load(authority, feed).await?;
    ensure!(
        actual == revision,
        "active layout changed before topology admission"
    );
    let (mut pending, pending_revision) = load(authority, feed).await?;
    let parent = authority
        .assignment(feed)
        .await?
        .context("maintainer assignment absent")?
        .1;
    pending.parent = parent;
    let tables = current
        .tables
        .keys()
        .chain(next.tables.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let changed = tables
        .into_iter()
        .filter(|table| {
            current.tables.get(table) != next.tables.get(table) || delivery_move == Some(*table)
        })
        .collect::<Vec<_>>();
    if changed.is_empty() {
        return Ok(Receipt {
            marker: (crate::source::layout::key(feed), revision),
        });
    }
    let mut markers = Vec::new();
    let mut staged = Vec::new();
    merge::confirm_working(authority, feed).await?;
    let (merges, _) = merge::load_registry(authority, feed).await?;
    for table in changed {
        let before = current.tables.get(&table).cloned();
        let after = next.tables.get(&table).cloned();
        if let Some(old) = pending.transitions.get(&table) {
            ensure!(
                old.after == after
                    && old.kind == kind
                    && old.source_only == source_only
                    && old.abort.is_none(),
                "table already has a different pending topology operation"
            );
            let marker_key = format!("{}/request/{table}", key(feed));
            let (_, revision) = authority
                .assignment(&marker_key)
                .await?
                .context("pending topology marker absent")?;
            markers.push((marker_key, revision, None));
            continue;
        }
        ensure!(
            merges.values().all(|merge| merge.table != table),
            "table merge has not accepted delivery"
        );
        let old = before
            .as_ref()
            .or_else(|| fallbacks.get(&table))
            .context("topology has no original geometry")?
            .spans
            .clone();
        let active = after
            .as_ref()
            .into_iter()
            .flat_map(|layout| layout.spans.iter())
            .map(|replica| crate::span_sink::identity(table, &replica.id, &replica.span))
            .collect::<BTreeSet<_>>();
        let merges = next
            .merges
            .iter()
            .filter(|(id, _)| active.contains(*id))
            .map(|(id, parents)| (id.clone(), parents.clone()))
            .collect();
        let id = uuid::Uuid::new_v4().to_string();
        let marker_key = format!("{}/request/{table}", key(feed));
        let marker = serde_json::to_vec(&Marker {
            table,
            id: id.clone(),
        })?;
        let delivery = if delivery_move == Some(table) {
            let revision = authority
                .assignment(&hint(feed, table))
                .await?
                .map_or(0, |(_, revision)| revision);
            Some(DeliveryMove::new(
                after.as_ref().context("MQ move has no target layout")?,
                &authority.captures().await?,
                revision,
            )?)
        } else {
            None
        };
        let transition = Transition {
            id,
            table,
            kind: kind.into(),
            source_only,
            delivery,
            before,
            after,
            old,
            merges,
            abort: None,
        };
        if kind == "merge" && !source_only {
            merge::admissible(authority, feed, &transition).await?;
        }
        pending.transitions.insert(table, transition);
        staged.push(table);
        markers.push((marker_key, 0, Some(marker)));
    }
    // API requests currently address one table. A bounded atomic cohort also
    // permits callers to submit several independent deltas together.
    ensure!(
        markers.len() <= 6,
        "too many tables in one topology admission"
    );
    ensure!(
        pending
            .transitions
            .values()
            .filter(|t| t.delivery.is_some())
            .count()
            <= 3,
        "too many ordered delivery moves in one topology cohort"
    );
    if markers.iter().all(|(_, _, value)| value.is_none()) {
        return Ok(Receipt {
            marker: (markers[0].0.clone(), markers[0].1),
        });
    }
    let mut bindings = vec![
        (feed.to_owned(), parent),
        (crate::source::layout::key(feed), revision),
        (key(feed), pending_revision),
    ];
    bindings.extend(pending.transitions.values().filter_map(|transition| {
        transition
            .delivery
            .as_ref()
            .map(|delivery| (hint(feed, transition.table), delivery.revision))
    }));
    let bound = authority.bind_assignments(&bindings).await?;
    let mut writes = vec![
        (bound.clone(), key(feed), serde_json::to_vec(&pending)?),
        (bound.clone(), barrier(feed), b"true".to_vec()),
    ];
    for (name, _, value) in &markers {
        if let Some(value) = value {
            writes.push((bound.clone(), name.clone(), value.clone()));
        }
    }
    let assigned = Authority::assign_many(&writes, &authority.capture_id).await?;
    for table in staged {
        pending.transitions[&table].log_source_operation("staged", feed, parent);
    }
    let first = &markers[0];
    let marker_revision = if first.2.is_some() {
        assigned[writes
            .iter()
            .position(|(_, name, _)| name == &first.0)
            .unwrap()]
        .epoch
    } else {
        first.1
    };
    Ok(Receipt {
        marker: (first.0.clone(), marker_revision),
    })
}

pub(crate) async fn completed(
    authority: &Authority,
    feed: &str,
    receipt: &(String, u64),
) -> Result<bool> {
    if !receipt.0.starts_with(&format!("{}/request/", key(feed))) {
        return Ok(true);
    }
    let (bytes, revision) = authority
        .assignment(&receipt.0)
        .await?
        .context("topology request marker absent")?;
    ensure!(revision == receipt.1, "topology request was superseded");
    let marker: Marker = serde_json::from_slice(&bytes)?;
    let (pending, pending_revision) = load(authority, feed).await?;
    let mut bindings = vec![(receipt.0.clone(), revision), (key(feed), pending_revision)];
    let mut records = Vec::new();
    for name in [aborts_key(feed), results_key(feed)] {
        let record = authority.assignment(&name).await?;
        bindings.push((name, record.as_ref().map_or(0, |(_, revision)| *revision)));
        records.push(record.map(|(bytes, _)| bytes));
    }
    let aborted: BTreeMap<String, String> = match &records[0] {
        Some(bytes) => serde_json::from_slice(bytes)?,
        None => BTreeMap::new(),
    };
    let results: BTreeMap<i64, String> = match &records[1] {
        Some(bytes) => serde_json::from_slice(bytes)?,
        None => BTreeMap::new(),
    };
    if !authority.assignments_unchanged(&bindings).await? {
        return Ok(false);
    }
    completion(&marker, &pending, &aborted, &results)
}
fn completion(
    marker: &Marker,
    pending: &Pending,
    aborted: &BTreeMap<String, String>,
    results: &BTreeMap<i64, String>,
) -> Result<bool> {
    if let Some(transition) = pending
        .transitions
        .get(&marker.table)
        .filter(|t| t.id == marker.id)
    {
        if let Some(abort) = &transition.abort {
            anyhow::bail!("source topology aborted: {}", abort.reason);
        }
        return Ok(false);
    }
    if let Some(reason) = aborted.get(&marker.id) {
        anyhow::bail!("source topology aborted: {reason}");
    }
    Ok(results.get(&marker.table) == Some(&marker.id))
}

async fn root(authority: &Authority, feed: &str) -> Result<Option<(Authority, String, u64)>> {
    let Some((bytes, revision)) = authority.assignment(feed).await? else {
        return Ok(None);
    };
    let work: crate::server::MaintainerWork = serde_json::from_slice(&bytes)?;
    let Some(source) =
        work.routing_source(feed, &authority.capture_id, authority.coordinator_epoch)?
    else {
        return Ok(None);
    };
    if !authority
        .captures()
        .await?
        .iter()
        .any(|(capture, _)| capture == &work.target)
    {
        return Ok(None);
    }
    Ok(Some((
        authority
            .assigned(feed, revision, &work.coordinator, work.coordinator_epoch)
            .await?,
        work.target,
        source,
    )))
}

// Normal bootstrap performs the actual monotonic local routing fence before
// returning its snapshot. It is also used to release the exact current fence.
async fn synchronize(
    parent: &Authority,
    feed: &str,
    target: &str,
    source: u64,
    round: u64,
) -> Result<()> {
    let client = parent
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    for (capture, address) in parent.captures().await? {
        let request = json!({"feed":feed,"revision":parent.epoch,"round":round.max(1)});
        let reply = crate::messaging::command(
            client
                .post(parent.tls.uri(&address, "/api/rust/bootstrap/normal"))
                .json(&request),
            parent,
            &capture,
            "bootstrap/normal",
        )
        .await?;
        ensure!(
            reply.status().is_success(),
            "routing fence peer rejected current maintainer"
        );
        let value: Value = reply.json()?;
        ensure!(
            value["request"] == request
                && value["source"] == source
                && value["capture"] == capture
                && value["maintainer"] == target
                && value["snapshot"]["capture_id"] == capture,
            "foreign routing fence snapshot"
        );
    }
    parent.check().await
}

pub(crate) struct Ready {
    pending: Pending,
    revision: u64,
    parent: Authority,
}
pub(crate) async fn poll(authority: &Authority, feed: &str) -> Result<Option<Ready>> {
    let (mut pending, mut revision) = load(authority, feed).await?;
    if pending.transitions.is_empty() {
        return Ok(Some(Ready {
            pending,
            revision,
            parent: authority.clone(),
        }));
    }
    let Some((parent, target, source)) = root(authority, feed).await? else {
        return Ok(None);
    };
    if pending.parent != parent.epoch {
        pending.parent = parent.epoch;
        revision = parent
            .bind_assignment(&key(feed), revision)
            .await?
            .assign(
                &key(feed),
                serde_json::to_vec(&pending)?,
                &parent.capture_id,
            )
            .await?
            .epoch;
        log::info!(
            "resume pending source topology feed={feed} parent={} operations={}",
            parent.epoch,
            pending.transitions.len()
        );
        for transition in pending.transitions.values() {
            transition.log_source_operation("restored", feed, parent.epoch);
        }
    }
    // Leave the persisted requests available for recovery without holding
    // the drain gate across a maintainer change.
    if pending.transitions.values().any(|t| t.source_only)
        && crate::failpoints::active("ticdc-rs/server/MQTopologyBeforePublish").await
    {
        return Ok(None);
    }
    synchronize(&parent, feed, &target, source, revision).await?;
    if !merge::prepare(&parent, feed, &pending, revision).await? {
        return Ok(None);
    }
    let captures = parent.captures().await?;
    let selected = pending
        .transitions
        .values()
        .flat_map(|transition| transition.retiring_registered(feed, &captures))
        .collect::<BTreeSet<_>>();
    if !removal::retire_selected(&parent, feed, &selected).await? {
        return Ok(None);
    }
    Ok(Some(Ready {
        pending,
        revision,
        parent,
    }))
}
impl Ready {
    pub(crate) async fn commit(self, feed: &str) -> Result<()> {
        if self.pending.transitions.is_empty() {
            return Ok(());
        }
        let (plan, revision) = Plan::load(&self.parent, feed).await?;
        let mut next = plan.clone();
        for transition in self.pending.transitions.values() {
            ensure!(
                plan.tables.get(&transition.table) == transition.before.as_ref(),
                "active table layout changed during pending topology"
            );
            let after = transition
                .abort
                .as_ref()
                .map_or(&transition.after, |abort| &abort.restore);
            match after {
                Some(layout) => {
                    next.tables.insert(transition.table, layout.clone());
                }
                None => {
                    next.tables.remove(&transition.table);
                }
            }
            if transition.abort.is_none() {
                next.merges.extend(transition.merges.clone());
            }
        }
        let results_record = self.parent.assignment(&results_key(feed)).await?;
        let mut results: BTreeMap<i64, String> = match &results_record {
            Some((bytes, _)) => serde_json::from_slice(bytes)?,
            None => BTreeMap::new(),
        };
        results.extend(
            self.pending
                .transitions
                .values()
                .filter(|transition| transition.abort.is_none())
                .map(|transition| (transition.table, transition.id.clone())),
        );
        let aborts_record = self.parent.assignment(&aborts_key(feed)).await?;
        let mut aborted: BTreeMap<String, String> = match &aborts_record {
            Some((bytes, _)) => serde_json::from_slice(bytes)?,
            None => BTreeMap::new(),
        };
        let (mut merges, merges_revision) = merge::load_registry(&self.parent, feed).await?;
        for transition in self
            .pending
            .transitions
            .values()
            .filter(|t| t.abort.is_some())
        {
            // A post-commit cancellation supersedes that merge's earlier
            // layout result. Keep unrelated completed table operations intact.
            if results.get(&transition.table) == Some(&transition.id) {
                results.remove(&transition.table);
            }
            aborted.insert(
                transition.id.clone(),
                transition.abort.as_ref().unwrap().reason.clone(),
            );
            merges.remove(&transition.id);
        }
        let mut bindings = vec![
            (crate::source::layout::key(feed), revision),
            (key(feed), self.revision),
            (
                aborts_key(feed),
                aborts_record.as_ref().map_or(0, |(_, revision)| *revision),
            ),
            (merge::registry_key(feed), merges_revision),
            (
                results_key(feed),
                results_record.as_ref().map_or(0, |(_, revision)| *revision),
            ),
        ];
        bindings.extend(self.pending.transitions.values().filter_map(|transition| {
            transition
                .delivery
                .as_ref()
                .map(|delivery| (hint(feed, transition.table), delivery.revision))
        }));
        let bound = self.parent.bind_assignments(&bindings).await?;
        let mut writes = vec![
            (
                bound.clone(),
                crate::source::layout::key(feed),
                next.encoded()?,
            ),
            (
                bound.clone(),
                key(feed),
                serde_json::to_vec(&Pending::default())?,
            ),
            (
                bound.clone(),
                results_key(feed),
                serde_json::to_vec(&results)?,
            ),
            (
                bound.clone(),
                aborts_key(feed),
                serde_json::to_vec(&aborted)?,
            ),
            (
                bound.clone(),
                merge::registry_key(feed),
                serde_json::to_vec(&merges)?,
            ),
        ];
        for transition in self
            .pending
            .transitions
            .values()
            .filter(|t| t.abort.is_none())
        {
            if let Some(delivery) = &transition.delivery {
                writes.push((
                    bound.clone(),
                    hint(feed, transition.table),
                    delivery.encoded()?,
                ));
            }
        }
        Authority::assign_many(&writes, &self.parent.capture_id).await?;
        for transition in self.pending.transitions.values() {
            let event = if transition.abort.is_none() {
                "committed"
            } else {
                "aborted"
            };
            transition.log_source_operation(event, feed, self.parent.epoch);
        }
        Ok(())
    }
}
pub(crate) async fn release(authority: &Authority, feed: &str) -> Result<()> {
    if let Some((parent, target, source)) = root(authority, feed).await? {
        synchronize(&parent, feed, &target, source, parent.epoch).await?;
    }
    Ok(())
}

#[cfg(test)]
mod origin_tests {
    use super::*;

    fn recorded() -> (Value, Transition, Vec<(String, String)>) {
        let recording: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/native-topology-whole-origin-drain.json"
        ))
        .unwrap();
        let origin = &recording["origin"];
        let table = recording["selected"].as_i64().unwrap();
        let old = Replica {
            id: origin["id"].as_str().unwrap().into(),
            capture: recording["target"]["id"].as_str().unwrap().into(),
            span: serde_json::from_value(origin["span"].clone()).unwrap(),
        };
        let mut next = old.clone();
        next.capture = recording["destination"]["id"].as_str().unwrap().into();
        let transition = Transition {
            id: "recorded-whole-move".into(),
            table,
            kind: "move".into(),
            source_only: false,
            delivery: None,
            before: None,
            after: Some(Layout {
                physical: vec![table],
                spans: vec![next],
            }),
            old: vec![old],
            merges: BTreeMap::new(),
            abort: None,
        };
        let captures = recording["captures"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|capture| {
                (
                    capture["id"].as_str().unwrap().into(),
                    capture["address"].as_str().unwrap().into(),
                )
            })
            .collect();
        (recording, transition, captures)
    }

    #[test]
    fn recorded_whole_topology_visits_the_actual_old_birth_on_registered_members() {
        let (recording, transition, captures) = recorded();
        let feed = recording["origin"]["feed"].as_str().unwrap();
        let actual = (
            recording["origin"]["host"].as_str().unwrap().to_owned(),
            recording["origin"]["role"].as_str().unwrap().to_owned(),
        );
        assert!(!transition.retiring(feed).contains(&actual));
        let selected = transition.retiring_registered(feed, &captures);
        assert!(selected.contains(&actual));
        assert_eq!(selected.len(), captures.len());
        assert!(selected.iter().all(|(_, role)| role == &actual.1));
        // An implicit move can reuse the same dispatcher role on its destination.
        // An old birth already there must also close before the new plan commits.
        assert!(selected.contains(&(
            recording["destination"]["id"].as_str().unwrap().to_owned(),
            actual.1,
        )));
    }

    #[test]
    fn explicit_old_layout_keeps_its_recorded_retirement_geometry() {
        let (recording, mut transition, captures) = recorded();
        let feed = recording["origin"]["feed"].as_str().unwrap();
        transition.before = Some(Layout {
            physical: vec![transition.table],
            spans: transition.old.clone(),
        });
        assert_eq!(
            transition.retiring_registered(feed, &captures),
            transition.retiring(feed)
        );
        assert_eq!(transition.retiring_registered(feed, &captures).len(), 1);
    }

    #[test]
    fn source_only_topology_does_not_retire_independent_sql_delivery_births() {
        let (recording, mut transition, captures) = recorded();
        let feed = recording["origin"]["feed"].as_str().unwrap();
        transition.source_only = true;
        assert!(transition.retiring_registered(feed, &captures).is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mq_delivery_move_preserves_its_compare_and_requires_one_live_capture() {
        let replica = |id: &str, start, end| Replica {
            id: id.into(),
            capture: "b".into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let mut layout = Layout {
            physical: vec![42],
            spans: vec![replica("left", 1, 2), replica("right", 2, 3)],
        };
        let captures = vec![
            ("a".into(), "node-a:8300".into()),
            ("b".into(), "node-b:8301".into()),
        ];
        let movement = DeliveryMove::new(&layout, &captures, 17).unwrap();
        let recovered: DeliveryMove =
            serde_json::from_slice(&serde_json::to_vec(&movement).unwrap()).unwrap();
        assert_eq!(recovered, movement);
        assert_eq!(recovered.revision, 17);
        assert_eq!(
            serde_json::from_slice::<Value>(&recovered.encoded().unwrap()).unwrap(),
            json!({"capture":"b","address":"node-b:8301"})
        );
        assert!(DeliveryMove::new(&layout, &captures[..1], 17).is_err());
        layout.spans[1].capture = "a".into();
        assert!(DeliveryMove::new(&layout, &captures, 17).is_err());
        layout.spans.clear();
        assert!(DeliveryMove::new(&layout, &captures, 17).is_err());
    }

    #[test]
    fn a_pending_cancellation_supersedes_its_earlier_layout_success_before_cleanup() {
        let marker = Marker {
            table: 42,
            id: "merge".into(),
        };
        let results = BTreeMap::from([(42, marker.id.clone())]);
        let mut pending = Pending::default();
        let mut aborted = BTreeMap::new();
        assert!(completion(&marker, &pending, &aborted, &results).unwrap());
        pending.transitions.insert(
            42,
            Transition {
                id: marker.id.clone(),
                table: 42,
                kind: "merge".into(),
                source_only: false,
                delivery: None,
                before: None,
                after: None,
                old: vec![],
                merges: BTreeMap::new(),
                abort: None,
            },
        );
        assert!(!completion(&marker, &pending, &aborted, &results).unwrap());
        pending.transitions.get_mut(&42).unwrap().abort = Some(Abort {
            reason: "origin removed".into(),
            restore: None,
        });
        assert!(completion(&marker, &pending, &aborted, &results)
            .unwrap_err()
            .to_string()
            .contains("origin removed"));
        pending.transitions.clear();
        aborted.insert(marker.id.clone(), "origin removed".into());
        assert!(completion(&marker, &pending, &aborted, &results).is_err());
        aborted.clear();
        aborted.insert("unrelated".into(), "other operation".into());
        assert!(completion(&marker, &pending, &aborted, &results).unwrap());
    }
    #[test]
    fn recovered_intent_retires_moved_and_split_instances_but_keeps_unchanged_ranges() {
        let replica = |id: &str, capture: &str, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let kept = replica("kept", "node-a", 0, 10);
        let moved = replica("moved", "node-a", 10, 20);
        let split = replica("split", "node-b", 20, 40);
        let before = Layout {
            physical: vec![42],
            spans: vec![kept.clone(), moved.clone(), split.clone()],
        };
        let after = Layout {
            physical: vec![42],
            spans: vec![
                kept,
                replica("moved", "node-c", 10, 20),
                replica("left", "node-b", 20, 30),
                replica("right", "node-b", 30, 40),
            ],
        };
        let pending = Pending {
            parent: 100,
            transitions: BTreeMap::from([(
                42,
                Transition {
                    id: "operation".into(),
                    table: 42,
                    kind: "replace".into(),
                    source_only: false,
                    delivery: None,
                    old: before.spans.clone(),
                    before: Some(before),
                    after: Some(after),
                    merges: BTreeMap::new(),
                    abort: None,
                },
            )]),
        };
        let recovered: Pending =
            serde_json::from_slice(&serde_json::to_vec(&pending).unwrap()).unwrap();
        assert_eq!(recovered, pending);
        let expected = [moved, split]
            .into_iter()
            .map(|old| {
                (
                    old.capture,
                    format!(
                        "{}/span/{}",
                        slot("feed"),
                        crate::span_sink::identity(42, &old.id, &old.span)
                    ),
                )
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(recovered.transitions[&42].retiring("feed"), expected);
    }
}
