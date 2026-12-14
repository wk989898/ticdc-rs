//! Native mode 0 selects SQL replay, mode 1 selects native redo log writers.
use super::*;
use crate::{
    catalog::Catalog,
    source::layout::{Layout, Plan, Replica},
};
use std::collections::BTreeMap;
fn writer(mode: Option<&str>) -> bool {
    mode.and_then(|s| s.parse::<i64>().ok()) == Some(1)
}
async fn context(
    manager: &Manager,
    id: &str,
    mode: Option<&str>,
) -> Result<(String, Catalog, crate::redo::Meta)> {
    ensure!(
        manager.manifest.feeds[id].state == "normal",
        "[CDC:ErrAPIInvalidParam]redo scheduling requires an active changefeed"
    );
    let redo = manager.redo(id)?.context("redo is not enabled")?;
    let meta = crate::redo::managed::meta(&redo.location, &redo.owner)
        .await?
        .context("redo archive is initializing")?;
    ensure!(
        meta.capture["cluster_id"].as_u64() == Some(manager.manifest.binding.cluster_id),
        "redo source cluster changed"
    );
    let feed = if writer(mode) {
        format!("{}:redo:{}", manager.manifest.binding.cluster_id, meta.id)
    } else {
        crate::redo::ranges::feed(&redo.owner, &meta.id)
    };
    let catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
    Ok((feed, catalog, meta))
}
/// None requests a retry after releasing the manager lock; no intent was persisted.
pub(super) async fn change(
    manager: &mut Manager,
    id: &str,
    physical: i64,
    target: Option<&str>,
    mode: Option<&str>,
    action: &str,
) -> Result<Option<Json<Value>>, ApiError> {
    if matches!(action, "split" | "merge") && manager.config(id).region_split.is_none() {
        return Err(bad(
            "[CDC:ErrAPIInvalidParam]redo range splitting requires enable_table_across_nodes",
        ));
    }
    let (feed, catalog, meta) = context(manager, id, mode).await?;
    let authority = manager
        .base
        .authority
        .clone()
        .context("coordinator has no authority")?;
    let admission = authority.admit(&crate::source::layout::key(&feed)).await?;
    let captures = authority.captures().await?;
    let table = catalog
        .tables()?
        .into_iter()
        .find(|t| t.present() && t.physical.contains(&physical))
        .ok_or_else(|| bad("[CDC:ErrTableIsNotFounded]table is absent from the changefeed"))?;
    let (mut plan, revision) = Plan::load(&authority, &feed).await?;
    if writer(mode)
        && crate::redo::topology::submitted(
            &admission.authority,
            &meta,
            table.id,
            physical,
            action,
            target,
        )
        .await?
    {
        return Ok(Some(Json(json!({}))));
    }
    let mut layout = plan
        .layout(&table)
        .cloned()
        // Only move existing dispatchers. Persisting a synthetic whole-table
        // fallback here would suppress the scheduler's initial Region split.
        .ok_or_else(|| bad("[CDC:ErrTableIsNotFounded]redo range layout is still initializing"))?;
    match action {
        "split" => {
            if layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == physical)
                .count()
                > 1
            {
                return Ok(Some(Json(json!({}))));
            }
            let mut pd = manager.feed_pd(id).await?;
            let spec = manager
                .config(id)
                .region_split
                .context("missing Region splitter")?;
            let mut spans = Vec::new();
            for replica in layout.spans {
                if replica.span.table_id != physical {
                    spans.push(replica);
                    continue;
                }
                let selected = spec.split(&mut pd, &replica.span).await?;
                if selected.len() == 1 {
                    spans.push(replica);
                } else {
                    for span in selected {
                        spans.push(Replica {
                            id: uuid::Uuid::new_v4().to_string(),
                            capture: replica.capture.clone(),
                            span,
                        });
                    }
                }
            }
            layout.spans = spans;
        }
        "merge" => {
            let mut selected = Layout {
                physical: vec![physical],
                spans: layout
                    .spans
                    .iter()
                    .filter(|r| r.span.table_id == physical)
                    .cloned()
                    .collect(),
            };
            if super::spans::merge(&mut selected).is_none() {
                return Ok(Some(Json(json!({}))));
            }
            layout.spans.retain(|r| r.span.table_id != physical);
            layout.spans.extend(selected.spans);
        }
        "move" | "move_one" => {
            let target = target.unwrap_or_default();
            if !captures.iter().any(|(id, _)| id == target) {
                return Err(bad("[CDC:ErrAPIInvalidParam]target capture is absent"));
            }
            if action == "move_one"
                && layout
                    .spans
                    .iter()
                    .filter(|r| r.span.table_id == physical)
                    .count()
                    != 1
            {
                return Err(bad("[CDC:ErrTableIsNotFounded]move_table requires exactly one dispatcher; use move_split_table for a split table"));
            }
            if layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == physical)
                .all(|r| r.capture == target)
            {
                return Ok(Some(Json(json!({}))));
            }
            for replica in layout
                .spans
                .iter_mut()
                .filter(|r| r.span.table_id == physical)
            {
                replica.capture = target.into();
            }
        }
        _ => unreachable!(),
    }
    layout.validate(&table).map_err(bad)?;
    plan.tables.insert(table.id, layout);
    if writer(mode) {
        if let Err(error) =
            crate::redo::topology::stage(&admission.authority, &meta, &plan, revision, action).await
        {
            if error.is::<crate::redo::topology::MergeParentsInitializing>() {
                return Ok(None);
            }
            return Err(error.into());
        }
    } else {
        manager
            .connect(id)
            .await?
            .close()
            .await
            .map_err(anyhow::Error::from)?;
        manager.quiesce_replay_ranges(id).await?;
        plan.commit(&admission.authority, &feed, revision).await?;
        manager.launch(id, None).await?;
    }
    Ok(Some(Json(json!({}))))
}
async fn inventory(
    manager: &Manager,
    id: &str,
    mode: Option<&str>,
) -> Result<BTreeMap<String, (String, i64)>> {
    super::inventory::read(|| inventory_once(manager, id, mode)).await
}
async fn inventory_once(
    manager: &Manager,
    id: &str,
    mode: Option<&str>,
) -> Result<BTreeMap<String, (String, i64)>> {
    let (feed, _, meta) = context(manager, id, mode).await?;
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    authority.check().await?;
    let (plan, revision) = Plan::load(authority, &feed).await?;
    let mut revisions = vec![(crate::source::layout::key(&feed), revision)];
    if writer(mode) {
        let (_, pending_revision) = crate::redo::topology::load(authority, &feed).await?;
        revisions.push((crate::redo::topology::key(&feed), pending_revision));
    }
    let parent = authority
        .assignment(&manager.key(id))
        .await?
        .context("maintainer assignment absent")?
        .1;
    let kind = if writer(mode) { "writer" } else { "replay" };
    let client = authority
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(anyhow::Error::from)?;
    let mut roles = BTreeMap::new();
    let captures = authority.captures().await?;
    for (capture, address) in &captures {
        let response: Value = client
            .get(authority.tls.uri(address, "/api/rust/redo/dispatchers"))
            .send()
            .await
            .map_err(anyhow::Error::from)?
            .error_for_status()
            .map_err(anyhow::Error::from)?
            .json()
            .await
            .map_err(anyhow::Error::from)?;
        if response["capture_id"] != *capture {
            continue;
        }
        for actor in response["items"].as_array().into_iter().flatten().chain(
            response["operators"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|operator| writer(mode) && operator["action"] == "create"),
        ) {
            if actor["namespace"] != feed
                || actor["archive"] != meta.id
                || actor["kind"] != kind
                || actor["capture"] != *capture
                || actor["layout_revision"].as_u64() != Some(revision)
                || actor["parent_epoch"].as_u64() != Some(parent)
            {
                continue;
            }
            let Some(role) = actor["role"].as_str() else {
                continue;
            };
            let current = if writer(mode) && !actor["discovery"].is_null() {
                crate::redo::discovery::current(authority, actor).await?
            } else if writer(mode) && actor["state"] == "preparing" {
                crate::redo::topology::preparing_report(authority, actor).await?
            } else {
                authority
                    .assignment(role)
                    .await?
                    .is_some_and(|(_, r)| Some(r) == actor["revision"].as_u64())
            };
            if current {
                let shape = &actor["shape"];
                let physical = if shape["table"] == 0 && shape["span"].is_null() {
                    0
                } else {
                    shape["span"]["table_id"]
                        .as_i64()
                        .filter(|id| *id > 0)
                        .context("redo dispatcher has no physical table")?
                };
                roles.insert(role.to_owned(), (capture.clone(), physical));
            }
        }
    }
    // The accepted plan includes absent tasks throughout topology changes.
    // Preserve verified actor placements and expose absent ranges without
    // assigning them to the plan's intended destination.
    let capture = crate::redo::actors::maintainer(authority, &meta, parent).await?;
    ensure!(
        captures.iter().any(|(id, _)| *id == capture),
        "redo maintainer capture is absent"
    );
    let kind = if writer(mode) {
        crate::redo::actors::Kind::Writer
    } else {
        crate::redo::actors::Kind::Replay
    };
    crate::redo::actors::include_scheduled_ranges(&meta, &plan, kind, &mut roles)?;
    // SQL replay's trigger is the publisher, outside the range registry.
    if !writer(mode) {
        roles.insert(format!("{feed}/publisher"), (capture, 0));
    }
    revisions.push((manager.key(id), parent));
    if !authority.assignments_unchanged(&revisions).await? {
        return Err(super::inventory::Changed("redo").into());
    }
    authority.check().await?;
    Ok(roles)
}

pub(super) async fn count(
    manager: &Manager,
    id: &str,
    mode: Option<&str>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        json!({"count":inventory(manager,id,mode).await?.len()}),
    ))
}

pub(super) async fn tables(
    manager: &Manager,
    id: &str,
    mode: Option<&str>,
) -> Result<Json<Value>, ApiError> {
    let mut nodes = BTreeMap::<String, Vec<i64>>::new();
    for (capture, table) in inventory(manager, id, mode).await?.into_values() {
        // Native GetTables appends one physical table ID per dispatcher,
        // including table0 for the trigger. Split replicas are not deduplicated.
        nodes.entry(capture).or_default().push(table);
    }
    let items = nodes
        .into_iter()
        .map(|(node_id, mut table_ids)| {
            table_ids.sort_unstable();
            json!({"node_id":node_id,"table_ids":table_ids})
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"total":items.len(),"items":items})))
}
