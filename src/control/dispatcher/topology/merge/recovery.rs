//! Retain merge intent until actual delivery starts, including across a loss
//! of every peer that could otherwise report the preparing replacement.
use super::*;

pub(in crate::dispatcher::topology) fn registry_key(feed: &str) -> String {
    format!("{feed}/merge-operators")
}
pub(in crate::dispatcher::topology) async fn load(
    parent: &Authority,
    feed: &str,
) -> Result<(BTreeMap<String, Transition>, u64)> {
    match parent.assignment(&registry_key(feed)).await? {
        Some((bytes, revision)) => Ok((serde_json::from_slice(&bytes)?, revision)),
        None => Ok((BTreeMap::new(), 0)),
    }
}
pub(super) async fn retain(
    parent: &Authority,
    feed: &str,
    transition: &Transition,
    pending_revision: u64,
) -> Result<()> {
    let (mut saved, revision) = load(parent, feed).await?;
    if let Some(old) = saved.get(&transition.id) {
        ensure!(old == transition, "retained merge intent changed");
        return Ok(());
    }
    saved.insert(transition.id.clone(), transition.clone());
    parent
        .bind_assignments(&[
            (super::super::key(feed), pending_revision),
            (registry_key(feed), revision),
        ])
        .await?
        .assign(
            &registry_key(feed),
            serde_json::to_vec(&saved)?,
            &parent.capture_id,
        )
        .await?;
    Ok(())
}
fn lost(transition: &Transition, captures: &[(String, String)]) -> Result<bool> {
    if transition.abort.is_some() {
        return Ok(false);
    }
    Ok(children(transition)?.iter().any(|(child, parents)| {
        std::iter::once(child).chain(parents).any(|replica| {
            !captures
                .iter()
                .any(|(capture, _)| *capture == replica.capture)
        })
    }))
}

// Membership expiry, rather than a failed inventory RPC, is the authority to
// abort. Keep the decision durable before revoking or closing actual actors.
pub(crate) async fn cancel_lost(authority: &Authority, feed: &str) -> Result<()> {
    let (saved, _) = load(authority, feed).await?;
    let (pending, _) = super::super::load(authority, feed).await?;
    if saved.is_empty() && pending.transitions.values().all(|t| t.kind != "merge") {
        return Ok(());
    }
    let captures = authority.captures().await?;
    let candidates = saved
        .values()
        .chain(pending.transitions.values().filter(|t| t.kind == "merge"));
    let mut missing = false;
    for transition in candidates {
        missing |= lost(transition, &captures)?;
    }
    if !missing {
        return Ok(());
    }
    let Some((parent, _, _)) = super::super::root(authority, feed).await? else {
        return Ok(());
    };
    let _admission = parent.admit(&crate::source::layout::key(feed)).await?;
    let (plan, layout_revision) = Plan::load(&parent, feed).await?;
    let (saved, saved_revision) = load(&parent, feed).await?;
    let (mut pending, pending_revision) = super::super::load(&parent, feed).await?;
    let captures = parent.captures().await?;
    let mut candidates = saved;
    for transition in pending.transitions.values().filter(|t| t.kind == "merge") {
        candidates.insert(transition.id.clone(), transition.clone());
    }
    let mut cancelled = Vec::new();
    for mut transition in candidates.into_values() {
        if pending
            .transitions
            .get(&transition.table)
            .is_some_and(|t| t.abort.is_some())
            || !lost(&transition, &captures)?
        {
            continue;
        }
        ensure!(
            pending
                .transitions
                .get(&transition.table)
                .is_none_or(|t| t.id == transition.id),
            "another topology operation occupies an unfinished merge"
        );
        let current = plan.tables.get(&transition.table).cloned();
        ensure!(
            current == transition.before || current == transition.after,
            "unfinished merge geometry changed"
        );
        let restore = transition.before.clone();
        transition.before = current;
        transition.abort = Some(Abort {
            reason: "merge origin capture was removed".into(),
            restore,
        });
        cancelled.push((transition.table, transition.id.clone()));
        pending.transitions.insert(transition.table, transition);
    }
    if cancelled.is_empty() {
        return Ok(());
    }
    pending.parent = parent.epoch;
    let bound = parent
        .bind_assignments(&[
            (crate::source::layout::key(feed), layout_revision),
            (super::super::key(feed), pending_revision),
            (registry_key(feed), saved_revision),
        ])
        .await?;
    Authority::assign_many(
        &[
            (
                bound.clone(),
                super::super::key(feed),
                serde_json::to_vec(&pending)?,
            ),
            (bound.clone(), barrier(feed), b"true".to_vec()),
        ],
        &parent.capture_id,
    )
    .await?;
    for (table, operation) in cancelled {
        log::info!("abort merge operator feed={feed} table={table} operation={operation} reason=origin-capture-removed parent={}", parent.epoch);
    }
    Ok(())
}

fn adopted(
    actor: &Value,
    work: &Work,
    revision: u64,
    expected: (&str, i64, &Replica),
    epoch: (u64, &str, u64),
    frozen: bool,
) -> bool {
    let (feed, table, child) = expected;
    let (parent, coordinator, coordinator_epoch) = epoch;
    let Operation::Span { route, .. } = &work.operation else {
        return false;
    };
    actor["feed"] == feed
        && actor["capture"] == child.capture
        && actor["span"] == json!(child.span)
        && actor.get("merge").is_none()
        && actor.get("schema").is_none()
        && actor["control_parent"] == parent
        && actor["revision"] == revision
        && (matches!(
            actor["state"].as_str(),
            Some("idle" | "applying" | "pending_ddl")
        ) || frozen && actor["state"] == "fenced")
        && work.feed == feed
        && work.parent > 0
        && work.parent <= parent
        && work.coordinator_epoch > 0
        && work.coordinator_epoch <= coordinator_epoch
        && (work.coordinator_epoch < coordinator_epoch || work.coordinator == coordinator)
        && work.target.capture == child.capture
        && route.table == table
        && route.replica == child.id
        && route.capture == child.capture
        && route.span == child.span
        && actor["layout_revision"] == route.layout_revision
}

// A request or layout commit is insufficient. Retire the recovery intent only
// after an actual working child adopts its exact current delivery assignment.
pub(super) async fn finish(
    parent: &Authority,
    feed: &str,
    inventory: &BTreeMap<String, Value>,
) -> Result<()> {
    let (mut saved, revision) = load(parent, feed).await?;
    if saved.is_empty() {
        return Ok(());
    }
    let (pending, pending_revision) = super::super::load(parent, feed).await?;
    let (plan, layout_revision) = Plan::load(parent, feed).await?;
    let barrier_record = parent.assignment(&barrier(feed)).await?;
    let frozen = barrier_record
        .as_ref()
        .is_some_and(|(bytes, _)| bytes == b"true");
    let mut bindings = vec![
        (registry_key(feed), revision),
        (super::super::key(feed), pending_revision),
        (crate::source::layout::key(feed), layout_revision),
        (
            barrier(feed),
            barrier_record.map_or(0, |(_, revision)| revision),
        ),
    ];
    let mut finished = Vec::new();
    for (id, transition) in &saved {
        if pending.transitions.contains_key(&transition.table)
            || plan.tables.get(&transition.table) != transition.after.as_ref()
        {
            continue;
        }
        let mut working = true;
        for (child, _) in children(transition)? {
            let role = format!(
                "{}/span/{}",
                slot(feed),
                crate::span_sink::identity(transition.table, &child.id, &child.span)
            );
            let Some(actor) = inventory
                .get(&child.capture)
                .and_then(|v| v["spans"].as_array())
                .and_then(|actors| actors.iter().find(|a| a["role"] == role))
            else {
                working = false;
                break;
            };
            let Some((bytes, work_revision)) = parent.assignment(&role).await? else {
                working = false;
                break;
            };
            let work: Work = serde_json::from_slice(&bytes)?;
            if !adopted(
                actor,
                &work,
                work_revision,
                (feed, transition.table, &child),
                (parent.epoch, &parent.capture_id, parent.coordinator_epoch),
                frozen,
            ) {
                working = false;
                break;
            }
            bindings.push((role, work_revision));
        }
        if working {
            finished.push(id.clone());
        }
    }
    if finished.is_empty() {
        return Ok(());
    }
    for id in &finished {
        saved.remove(id);
    }
    parent
        .bind_assignments(&bindings)
        .await?
        .assign(
            &registry_key(feed),
            serde_json::to_vec(&saved)?,
            &parent.capture_id,
        )
        .await?;
    for operation in finished {
        log::info!(
            "merge operator accepted working child feed={feed} operation={operation} parent={}",
            parent.epoch
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_prior_parent_adoption_survives_a_new_fence_but_preparing_children_do_not() {
        let transition = super::super::tests::transition();
        let child = &transition.after.as_ref().unwrap().spans[0];
        let route = crate::span_sink::Route {
            table: transition.table,
            replica: child.id.clone(),
            span: child.span.clone(),
            capture: child.capture.clone(),
            layout_revision: 40,
            catalog_revision: 45,
            hint_revision: None,
        };
        let work: Work = serde_json::from_value(json!({"feed":"feed","parent":50,
            "coordinator":"old","coordinator_epoch":20,"target":{"capture":child.capture,"address":"node"},
            "source":7,"downstream":"mysql://root@local","upstream":"mysql://root@local",
            "operation":Operation::Span { route, memory:0, block:None },
            "sorter":crate::sorter::Spec::default(),"integrity":crate::integrity::Spec::default(),"checkpoint_override":false})).unwrap();
        let mut actor = json!({"feed":"feed","capture":child.capture,"span":child.span,
            "control_parent":100,"revision":60,"layout_revision":40,"state":"fenced"});
        let wanted = ("feed", transition.table, child);
        let epoch = (100, "new", 80);
        assert!(adopted(&actor, &work, 60, wanted, epoch, true));
        assert!(!adopted(&actor, &work, 60, wanted, epoch, false));
        assert!(!adopted(&actor, &work, 61, wanted, epoch, true));
        actor["merge"] = json!({"operation":transition.id});
        assert!(!adopted(&actor, &work, 60, wanted, epoch, true));
        actor.as_object_mut().unwrap().remove("merge");
        actor["state"] = json!("closing");
        assert!(!adopted(&actor, &work, 60, wanted, epoch, true));
    }
    #[test]
    fn membership_loss_aborts_only_unfinished_merge_participants() {
        let mut transition = super::super::tests::transition();
        assert!(!lost(
            &transition,
            &[("a".into(), "a".into()), ("b".into(), "b".into())]
        )
        .unwrap());
        assert!(lost(&transition, &[("a".into(), "a".into())]).unwrap());
        transition.abort = Some(Abort {
            reason: "removed".into(),
            restore: transition.before.clone(),
        });
        assert!(!lost(&transition, &[]).unwrap());
    }
    #[test]
    fn abort_drains_both_parent_births_and_the_preparing_child_before_restoring_ranges() {
        let mut transition = super::super::tests::transition();
        let original = transition.before.clone();
        let parents = transition.retiring("feed");
        assert_eq!(parents.len(), 2);
        // The same cancellation handles the post-commit window too.
        transition.before = transition.after.clone();
        transition.abort = Some(Abort {
            reason: "removed".into(),
            restore: original.clone(),
        });
        let retired = transition.retiring("feed");
        assert_eq!(retired.len(), 3);
        assert!(parents.is_subset(&retired));
        let restored: Transition =
            serde_json::from_slice(&serde_json::to_vec(&transition).unwrap()).unwrap();
        assert_eq!(restored.abort.unwrap().restore, original);
    }
}
