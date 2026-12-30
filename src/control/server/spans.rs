//! Durable source placement and native SQL range scheduling.
use super::inventory::Target as InventoryTarget;
use super::*;
use crate::codec::Table;
use crate::source::layout::{Layout, Plan, Replica};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

// Redo's source progress belongs to the published archive, independently of
// SQL delivery. Never consult the target to place these source subscriptions.
pub(super) async fn redo_source(
    manager: &Manager,
    id: &str,
) -> Result<Option<(String, crate::catalog::Catalog)>> {
    let Some(redo) = manager.redo(id)? else {
        return Ok(None);
    };
    let meta = crate::redo::managed::meta(&redo.location, &redo.owner)
        .await?
        .context("redo capture is still initializing")?;
    let source = meta.capture["cluster_id"]
        .as_u64()
        .context("redo source cluster is absent")?;
    ensure!(
        source == manager.manifest.binding.cluster_id,
        "redo source cluster changed"
    );
    let catalog = serde_json::from_value(meta.capture["catalog"].clone())
        .context("decode published redo source catalog")?;
    Ok(Some((format!("{source}:redo:{}", meta.id), catalog)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    revision: u64,
    table_id: i64,
    spans: Option<Vec<Replica>>,
}

pub(super) async fn get(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q, &id)?
    };
    let manager = state.lock().await;
    exists(&manager, &id)?;
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    let redo = redo_source(&manager, &id).await?;
    let feed = redo
        .as_ref()
        .map_or_else(|| manager.key(&id), |(feed, _)| feed.clone());
    let (plan, revision) = Plan::load(authority, &feed).await?;
    let mut result = json!({"revision":revision,"plan":plan});
    if redo.is_some() {
        result["source_feed"] = json!(feed);
        result["pending"] = json!(crate::redo::topology::load(authority, &feed).await?.0);
    } else {
        result["pending"] = json!(crate::dispatcher::topology::load(authority, &feed).await?.0);
    }
    Ok(Json(result))
}

pub(super) async fn put(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
    Json(request): Json<Request>,
) -> std::result::Result<Json<Value>, ApiError> {
    query(&q)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q, &id)?
    };
    let mut manager = state.lock().await;
    exists(&manager, &id)?;
    let entry = &manager.manifest.feeds[&id];
    if entry.state != "normal" || entry.filter.is_none() {
        return Err(bad("explicit source spans require an active catalog feed"));
    }
    let authority = manager
        .base
        .authority
        .clone()
        .context("coordinator has no authority")?;
    let redo = redo_source(&manager, &id).await?;
    let feed = redo
        .as_ref()
        .map_or_else(|| manager.key(&id), |(feed, _)| feed.clone());
    let _admission = authority.admit(&crate::source::layout::key(&feed)).await?;
    let (mut plan, revision) = Plan::load(&authority, &feed).await?;
    if request.revision != revision {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "source span layout revision changed".into(),
        ));
    }
    let captures = authority.captures().await?;
    let catalog = match &redo {
        Some((_, catalog)) => catalog.clone(),
        None => catalog(&manager, &id).await?,
    };
    let table = catalog
        .tables()?
        .into_iter()
        .find(|t| t.id == request.table_id && t.present())
        .ok_or_else(|| bad("table is absent from the durable changefeed catalog"))?;
    if let Some(spans) = request.spans {
        let layout = Layout {
            physical: table.physical.clone(),
            spans,
        };
        layout.validate(&table).map_err(bad)?;
        if !layout
            .spans
            .iter()
            .all(|r| captures.iter().any(|(capture, _)| *capture == r.capture))
        {
            return Err(bad("logical span target capture is absent"));
        }
        plan.tables.insert(table.id, layout);
    } else {
        plan.tables.remove(&table.id);
    }
    if redo.is_some() {
        let redo = manager
            .redo(&id)?
            .context("redo configuration disappeared")?;
        let meta = crate::redo::managed::meta(&redo.location, &redo.owner)
            .await?
            .context("redo archive initializing")?;
        crate::redo::topology::stage(&authority, &meta, &plan, revision, "replace").await?;
        drop(_admission);
        drop(manager);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let manager = state.lock().await;
            exists(&manager, &id)?;
            let (active, revision) = Plan::load(&authority, &feed).await?;
            let (pending, _) = crate::redo::topology::load(&authority, &feed).await?;
            if !pending.operations.contains_key(&request.table_id) {
                return Ok(Json(
                    json!({"revision":revision,"plan":active,"source_feed":feed}),
                ));
            }
            drop(manager);
            if tokio::time::Instant::now() >= deadline {
                return Err(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "redo topology is still waiting for Writer closure".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let receipt = apply(
        &mut manager,
        &id,
        plan,
        revision,
        "replace",
        request.table_id,
    )
    .await?;
    drop(_admission);
    drop(manager);
    let (plan, revision) = wait_layout(&state, &id, &receipt.marker).await?;
    Ok(Json(json!({"revision":revision,"plan":plan})))
}

pub(super) async fn apply(
    manager: &mut Manager,
    id: &str,
    plan: Plan,
    revision: u64,
    kind: &str,
    table_id: i64,
) -> Result<crate::dispatcher::topology::Receipt, ApiError> {
    if !manager.placements.contains_key(id) {
        manager.promote_local_maintainer(id).await?;
    }
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    let feed = manager.key(id);
    let (before, actual) = Plan::load(authority, &feed).await?;
    if actual != revision {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "source layout changed before staging".into(),
        ));
    }
    let tables = catalog(manager, id).await?.tables()?;
    let mut fallbacks = BTreeMap::new();
    for table in tables.iter().filter(|table| {
        table.present() && before.tables.get(&table.id) != plan.tables.get(&table.id)
    }) {
        let (target, _) = crate::dispatcher::target(authority, &feed, table.id).await?;
        fallbacks.insert(table.id, whole(table, &target.capture));
    }
    if kind == "move" && manager.config(id).mq.is_some() {
        return Ok(crate::dispatcher::topology::stage_move(
            authority, &feed, &plan, revision, &fallbacks, table_id,
        )
        .await?);
    }
    Ok(crate::dispatcher::topology::stage(
        authority,
        &feed,
        &plan,
        revision,
        &fallbacks,
        kind,
        manager.config(id).mq.is_some(),
    )
    .await?)
}

async fn wait_layout(
    state: &Shared,
    id: &str,
    receipt: &(String, u64),
) -> Result<(Plan, u64), ApiError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        {
            let manager = state.lock().await;
            exists(&manager, id)?;
            let authority = manager
                .base
                .authority
                .as_ref()
                .context("coordinator has no authority")?;
            if crate::dispatcher::topology::completed(authority, &manager.key(id), receipt).await? {
                return Ok(Plan::load(authority, &manager.key(id)).await?);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "source topology is still waiting for dispatcher closure".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[derive(Deserialize)]
pub(super) struct TableQuery {
    #[serde(rename = "tableID")]
    table: i64,
    #[serde(rename = "targetNodeID")]
    target: Option<String>,
    mode: Option<String>,
    #[serde(flatten)]
    api: ApiQuery,
}

pub(super) async fn catalog(manager: &Manager, id: &str) -> Result<crate::catalog::Catalog> {
    let entry = &manager.manifest.feeds[id];
    published_catalog(
        &manager.config(id),
        &manager.key(id),
        entry.downstream(&manager.base.downstream),
    )
    .await?
    .context("changefeed catalog is still initializing")
}

pub(super) async fn target_catalog(source: &InventoryTarget) -> Result<crate::catalog::Catalog> {
    published_catalog(&source.config, &source.feed, &source.downstream)
        .await?
        .context("changefeed catalog is still initializing")
}

async fn published_catalog(
    config: &Config,
    feed: &str,
    downstream: &str,
) -> Result<Option<crate::catalog::Catalog>> {
    if config.native_sql() {
        return Ok(crate::catalog::native::current(config, feed)
            .await?
            .map(|(_, catalog)| catalog));
    }
    let mut down = connect_feed(downstream).await?;
    let schema: std::result::Result<Option<String>, sqlx::Error> =
        sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut down)
            .await;
    down.close().await?;
    let schema = match schema {
        // The worker creates this private table during SQL initialization.
        Err(sqlx::Error::Database(error))
            if error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|error| matches!(error.number(), 1049 | 1146)) =>
        {
            None
        }
        result => result?,
    };
    schema
        .map(|schema| serde_json::from_str(&schema).context("decode scheduling catalog"))
        .transpose()
}

async fn change(
    state: Shared,
    id: String,
    q: TableQuery,
    action: &str,
) -> Result<Json<Value>, ApiError> {
    query(&q.api)?;
    let id = {
        let manager = state.lock().await;
        manager.api_id(&q.api, &id)?
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let redo_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let mut manager = state.lock().await;
        exists(&manager, &id)?;
        if manager.redo(&id)?.is_some() {
            if let Some(result) = super::redo_spans::change(
                &mut manager,
                &id,
                q.table,
                q.target.as_deref(),
                q.mode.as_deref(),
                action,
            )
            .await?
            {
                return Ok(result);
            }
            if tokio::time::Instant::now() >= redo_deadline {
                return Err(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "redo merge parent dispatchers are still initializing".into(),
                ));
            }
            // Let actor registration and control requests run before rebuilding
            // the plan and capturing the real parent instances on the retry.
            drop(manager);
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let entry = &manager.manifest.feeds[&id];
        let config = manager.config(&id);
        if entry.state != "normal"
            || !(config.span_sinks || config.mq.is_some())
            || config.region_split.is_none()
        {
            return Err(bad("[CDC:ErrRustUnsupportedFeature]range scheduling requires an active SQL or MQ changefeed with enable_table_across_nodes and without redo"));
        }
        // TiCDC ignores malformed mode strings and only selects redo for mode == 1.
        if q.mode.as_deref().and_then(|s| s.parse::<i64>().ok()) == Some(1) {
            return Ok(Json(json!({})));
        }
        let Some(catalog) = published_catalog(
            &config,
            &manager.key(&id),
            entry.downstream(&manager.base.downstream),
        )
        .await?
        else {
            if tokio::time::Instant::now() >= deadline {
                return Err(bad(
                    "[CDC:ErrTableIsNotFounded]changefeed catalog is still initializing",
                ));
            }
            // Let registration, lifecycle and other control requests run while the
            // existing worker publishes its initial catalog. Revalidate on retry.
            drop(manager);
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let authority = manager
            .base
            .authority
            .clone()
            .context("coordinator has no authority")?;
        let feed = manager.key(&id);
        let _admission = authority.admit(&crate::source::layout::key(&feed)).await?;
        let captures = authority.captures().await?;
        let table = catalog
            .tables()?
            .into_iter()
            .find(|t| t.present() && t.id == q.table)
            .ok_or_else(|| bad("[CDC:ErrTableIsNotFounded]table is absent from the changefeed"))?;
        let (mut plan, revision) = Plan::load(&authority, &feed).await?;
        // An early operator must retain the initial Region geometry instead of
        // persisting a whole fallback that suppresses the worker's initial split.
        if action != "split" && plan.layout(&table).is_none() {
            let mut pd = manager.feed_pd(&id).await?;
            plan.initialize_regions(
                &mut pd,
                &[&table],
                &captures,
                config.region_split.as_ref().unwrap(),
            )
            .await?;
        }
        let (active, _) = plan.active(&[&table], &captures)?;
        let mut layout = if let Some(layout) = active.get(&table.id) {
            layout.clone()
        } else {
            let (target, _) = crate::dispatcher::target(&authority, &feed, table.id).await?;
            whole(&table, &target.capture)
        };
        match action {
            "split" => {
                if layout.spans.len() > table.physical.len() {
                    return Ok(Json(json!({})));
                }
                let spec = manager
                    .config(&id)
                    .region_split
                    .context("missing Region splitter")?;
                let mut pd = manager.feed_pd(&id).await?;
                let mut split = Vec::new();
                for replica in &layout.spans {
                    for span in spec.split(&mut pd, &replica.span).await? {
                        split.push(Replica {
                            id: uuid::Uuid::new_v4().to_string(),
                            capture: replica.capture.clone(),
                            span,
                        });
                    }
                }
                if split.len() == layout.spans.len() {
                    return Ok(Json(json!({})));
                }
                layout.spans = split;
            }
            "merge" => {
                let Some((merged, parents)) = merge(&mut layout) else {
                    return Ok(Json(json!({})));
                };
                if config.mq.is_none()
                    && !crate::dispatcher::topology::merge::parents_ready(
                        &authority, &feed, table.id, &parents,
                    )
                    .await?
                {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ApiError(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "merge parent dispatchers are still initializing".into(),
                        ));
                    }
                    drop(_admission);
                    drop(manager);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                if config.mq.is_none() {
                    plan.merges.insert(
                        crate::span_sink::identity(table.id, &merged.id, &merged.span),
                        parents.to_vec(),
                    );
                }
            }
            "move" => {
                let target = q.target.as_deref().unwrap_or_default();
                if !captures.iter().any(|(id, _)| id == target) {
                    return Err(bad("[CDC:ErrAPIInvalidParam]target capture is absent"));
                }
                if layout.spans.iter().all(|r| r.capture == target)
                    && (config.mq.is_none()
                        || crate::dispatcher::target(&authority, &feed, table.id)
                            .await?
                            .0
                            .capture
                            == target)
                {
                    return Ok(Json(json!({})));
                }
                for replica in &mut layout.spans {
                    replica.capture = target.into();
                }
            }
            _ => unreachable!(),
        }
        layout.validate(&table).map_err(bad)?;
        plan.tables.insert(table.id, layout);
        // A request may arrive while the preceding MQ layout has not yet
        // produced any new ordered delivery progress. Unlike independent SQL
        // ranges, publishing another MQ layout invalidates every Source path.
        // Keep the active layout until its current maintainer acknowledges a
        // new prefix, or reaches a durable DDL boundary at which its in-flight
        // delivery can be retired and replayed. Do not stage a transition
        // while waiting: it prevents the replacement streams from opening.
        if config.mq.is_some() && matches!(action, "split" | "merge" | "move") {
            let ready = if let Some((_, parent)) = authority.assignment(&feed).await? {
                crate::source::layout::mq_manual_ready(&authority, &feed, revision, parent).await?
            } else {
                revision == 0
            };
            if !ready {
                if tokio::time::Instant::now() >= deadline {
                    return Err(ApiError(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "ordered MQ Source layout has not acknowledged new progress".into(),
                    ));
                }
                drop(_admission);
                drop(manager);
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        }
        apply(&mut manager, &id, plan, revision, action, table.id).await?;
        return Ok(Json(json!({})));
    }
}

pub(super) fn whole(table: &Table, capture: &str) -> Layout {
    Layout {
        physical: table.physical.clone(),
        spans: table
            .physical
            .iter()
            .zip(table.spans())
            .map(|(id, (start, end))| Replica {
                id: format!("table-{id}"),
                capture: capture.into(),
                span: crate::source::Span {
                    table_id: *id,
                    start,
                    end,
                },
            })
            .collect(),
    }
}

pub(super) fn merge(layout: &mut Layout) -> Option<(Replica, [Replica; 2])> {
    layout
        .spans
        .sort_unstable_by(|a, b| a.span.start.cmp(&b.span.start));
    let adjacent = |p: &[Replica]| {
        p[0].span.table_id == p[1].span.table_id && p[0].span.end == p[1].span.start
    };
    let index = layout
        .spans
        .windows(2)
        .position(|p| adjacent(p) && p[0].capture == p[1].capture)
        .or_else(|| layout.spans.windows(2).position(adjacent))?;
    let old_left = layout.spans[index].clone();
    let right = layout.spans.remove(index + 1);
    let left = &mut layout.spans[index];
    left.id = uuid::Uuid::new_v4().to_string();
    left.span.end = right.span.end.clone();
    Some((left.clone(), [old_left, right]))
}

pub(super) async fn split(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<TableQuery>,
) -> Result<Json<Value>, ApiError> {
    change(state, id, q, "split").await
}
pub(super) async fn merge_table(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<TableQuery>,
) -> Result<Json<Value>, ApiError> {
    change(state, id, q, "merge").await
}
pub(super) async fn move_split(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<TableQuery>,
) -> Result<Json<Value>, ApiError> {
    change(state, id, q, "move").await
}

#[derive(Deserialize)]
pub(super) struct CountQuery {
    mode: Option<String>,
    #[serde(flatten)]
    api: ApiQuery,
}
pub(super) async fn count(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<CountQuery>,
) -> Result<Json<Value>, ApiError> {
    query(&q.api)?;
    let (id, source, mq) = {
        let manager = state.lock().await;
        let id = manager.api_id(&q.api, &id)?;
        exists(&manager, &id)?;
        let entry = &manager.manifest.feeds[&id];
        let mq = entry.blackhole()
            || entry.kafka.is_some()
            || entry.pulsar.is_some()
            || entry.storage.is_some();
        let source = InventoryTarget::new(&manager, &id)?;
        (id, source, mq)
    };
    let mode = q.mode.as_deref();
    let count = if source.redo.is_some() {
        super::redo_spans::inventory(&source, mode).await?.len()
    } else if source.active() && source.filtered && mq {
        check_mode(mode)?;
        super::inventory::read(|| mq_snapshot(&source, false))
            .await?
            .count
    } else {
        inventory(&source, mode).await?.len()
    };
    source.validate(&state, &id).await?;
    Ok(Json(json!({"count":count})))
}

fn check_mode(mode: Option<&str>) -> Result<(), ApiError> {
    if mode.and_then(|s| s.parse::<i64>().ok()) == Some(1) {
        return Err(bad(
            "[CDC:ErrRustUnsupportedFeature]this changefeed has no redo dispatcher inventory",
        ));
    }
    Ok(())
}

pub(super) async fn mq_tables(
    source: &InventoryTarget,
    mode: Option<&str>,
) -> Result<Json<Value>, ApiError> {
    check_mode(mode)?;
    let snapshot = super::inventory::read(|| mq_snapshot(source, true)).await?;
    let items = snapshot
        .tables
        .into_iter()
        .map(|(node_id, table_ids)| json!({"node_id":node_id,"table_ids":table_ids}))
        .collect::<Vec<_>>();
    Ok(Json(json!({"total":items.len(),"items":items})))
}

async fn mq_snapshot(
    source: &InventoryTarget,
    with_owners: bool,
) -> Result<super::mq_inventory::Snapshot> {
    let authority = source
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    authority.check().await?;
    let feed = source.feed.clone();
    let blackhole = source.blackhole;
    // Blackhole counts also require live proof; its cursor has no SQL catalog.
    let with_owners = with_owners || blackhole;
    let Some((bytes, revision)) = authority.assignment(&feed).await? else {
        // A single capture can run the maintainer in the coordinator without
        // a placement. A catalog by itself could belong to a stopped worker.
        let running = source
            .local
            .as_ref()
            .filter(|worker| !worker.is_finished())
            .context("local MQ dispatcher maintainer is still initializing")?;
        let selection = if blackhole {
            Some(
                source
                    .stats
                    .as_ref()
                    .and_then(|stats| stats.blackhole_inventory.lock().unwrap().clone())
                    .ok_or(super::inventory::Changed("blackhole"))?,
            )
        } else {
            None
        };
        let count = super::mq_inventory::read(
            source,
            &authority.capture_id,
            with_owners,
            selection.as_ref(),
        )
        .await?;
        if blackhole
            && source
                .stats
                .as_ref()
                .and_then(|stats| stats.blackhole_inventory.lock().unwrap().clone())
                != selection
        {
            return Err(super::inventory::Changed("blackhole").into());
        }
        if running.is_finished() || authority.assignment(&feed).await?.is_some() {
            return Err(super::inventory::Changed("MQ").into());
        }
        authority.check().await?;
        return Ok(count);
    };
    let work: super::maintainer::Work = serde_json::from_slice(&bytes)?;
    ensure!(
        work.routing_source(&feed, &authority.capture_id, authority.coordinator_epoch)?
            == Some(source.cluster_id),
        "MQ dispatcher maintainer assignment is not current"
    );
    let (_, address) = authority
        .captures()
        .await?
        .into_iter()
        .find(|(capture, _)| capture == &work.target)
        .context("MQ dispatcher maintainer capture is absent")?;
    let client = authority
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .build()?;
    let inspect = || async {
        let tasks: Value = client
            .get(authority.tls.uri(&address, "/api/rust/maintainers"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            tasks["capture_id"] == work.target,
            "foreign MQ maintainer inventory"
        );
        let task = tasks["items"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|task| {
                task["feed"] == feed && task["revision"] == revision && task["state"] == "running"
            })
            .ok_or(super::inventory::Changed("MQ maintainer"))?;
        if blackhole {
            let selected = task
                .get("blackhole_inventory")
                .ok_or(super::inventory::Changed("blackhole"))?;
            Ok::<_, anyhow::Error>(Some(serde_json::from_value::<crate::blackhole::Inventory>(
                selected.clone(),
            )?))
        } else {
            Ok(None)
        }
    };
    let selection = inspect().await?;
    // The live Source subscriptions prove the logical data ranges. The
    // running maintainer owns their ordered acknowledgement stream and trigger.
    let count =
        super::mq_inventory::read(source, &work.target, with_owners, selection.as_ref()).await?;
    if blackhole && inspect().await? != selection {
        return Err(super::inventory::Changed("blackhole").into());
    }
    if !authority.assignments_unchanged(&[(feed, revision)]).await? {
        return Err(super::inventory::Changed("MQ").into());
    }
    authority.check().await?;
    Ok(count)
}

async fn inventory(
    source: &InventoryTarget,
    mode: Option<&str>,
) -> Result<BTreeMap<String, (String, i64)>, ApiError> {
    if !source.active() || !source.config.span_sinks {
        return Err(bad("[CDC:ErrRustUnsupportedFeature]dispatcher inventory requires an active SQL range changefeed"));
    }
    check_mode(mode)?;
    Ok(super::inventory::read(|| snapshot(source, true)).await?)
}

// A real ordinary Create can precede both SQL catalog publication and the
// independent observer. Reuse the native inventory's current-root proof.
pub(super) async fn scheduled_table(manager: &Manager, id: &str, table: i64) -> Result<bool> {
    if table <= 0 {
        return Ok(false);
    }
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    let source = InventoryTarget::new(manager, id)?;
    for (role, (_, physical)) in snapshot(&source, true).await? {
        if physical != table {
            continue;
        }
        if let Some((bytes, _)) = authority.assignment(&role).await? {
            let work: Value = serde_json::from_slice(&bytes)?;
            if work["feed"] == manager.key(id) && work["operation"]["route"]["table"] == table {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

async fn snapshot(
    source: &InventoryTarget,
    include_preparing: bool,
) -> Result<BTreeMap<String, (String, i64)>> {
    let authority = source
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    authority.check().await?;
    let feed = source.feed.clone();
    let (plan, layout_revision) = Plan::load(authority, &feed).await?;
    let (bytes, parent) = authority
        .assignment(&feed)
        .await?
        .context("maintainer assignment absent")?;
    let maintainer: super::maintainer::Work = serde_json::from_slice(&bytes)?;
    ensure!(
        maintainer.run
            && maintainer.coordinator == authority.capture_id
            && maintainer.coordinator_epoch == authority.coordinator_epoch
            && maintainer.binding.cluster_id == source.cluster_id
            && parent > maintainer.coordinator_epoch,
        "SQL dispatcher maintainer assignment is not current"
    );
    let catalog_assignment = authority
        .assignment(&crate::span_sink::catalog_key(&feed))
        .await?;
    let catalog_revision = catalog_assignment.as_ref().map(|(_, revision)| *revision);
    let barrier_record = authority
        .assignment(&crate::dispatcher::barrier(&feed))
        .await?;
    let barrier_revision = barrier_record.as_ref().map_or(0, |(_, revision)| *revision);
    let (_, pending_revision) = crate::dispatcher::topology::load(authority, &feed).await?;
    let frozen = barrier_record
        .as_ref()
        .is_some_and(|(value, _)| value == b"true");
    let client = authority
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(anyhow::Error::from)?;
    let captures = authority.captures().await?;
    ensure!(
        captures.iter().any(|(id, _)| *id == maintainer.target),
        "SQL dispatcher maintainer capture is absent"
    );
    let mut roles = BTreeMap::new();
    for (capture, address) in captures {
        let address = authority.tls.uri(&address, "");
        if capture == maintainer.target {
            let tasks: Value = client
                .get(format!("{address}/api/rust/maintainers"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if tasks["capture_id"] == capture {
                for task in tasks["items"].as_array().into_iter().flatten() {
                    if task["feed"] != feed
                        || task["revision"] != parent
                        || !matches!(task["state"].as_str(), Some("starting" | "running"))
                    {
                        continue;
                    }
                    let trigger = &task["table_trigger"];
                    if !trigger.is_null() {
                        if trigger["feed"] != feed
                            || trigger["capture"] != capture
                            || trigger["parent"] != parent
                            || trigger["instance"] != parent
                            || !matches!(
                                trigger["state"].as_str(),
                                Some("registered" | "running" | "retrying")
                            )
                        {
                            continue;
                        }
                        let session = trigger["session_revision"]
                            .as_u64()
                            .context("table-trigger session missing")?;
                        if session > 0
                            && !authority
                                .assignments_unchanged(&[(
                                    crate::dispatcher::schema::session_key(&feed),
                                    session,
                                )])
                                .await?
                        {
                            continue;
                        }
                    } else if task["state"] != "running" {
                        // Other sink modes still execute their DDL stream in
                        // the running engine rather than a separate observer.
                        continue;
                    }
                    roles.insert(format!("{feed}/table-trigger"), (capture.clone(), 0));
                }
            }
        }
        let response: Value = client
            .get(format!("{address}/api/rust/dispatchers"))
            .send()
            .await
            .map_err(anyhow::Error::from)?
            .error_for_status()
            .map_err(anyhow::Error::from)?
            .json()
            .await
            .map_err(anyhow::Error::from)?;
        if response["capture_id"] != capture {
            continue;
        }
        if include_preparing {
            for value in response["operators"].as_array().into_iter().flatten() {
                let request: crate::dispatcher::operators::Request =
                    serde_json::from_value(value.clone())?;
                if request.feed != feed
                    || request.parent != parent
                    || request.action != crate::dispatcher::operators::Action::Create
                {
                    continue;
                }
                request.validate(source.cluster_id, &feed, &capture)?;
                let accepted = if request.staged.is_some() {
                    crate::dispatcher::schema::scheduled(authority, &feed, parent, &request).await?
                } else if let Some((bytes, revision)) = authority.assignment(&request.role).await? {
                    let work: Value = serde_json::from_slice(&bytes)?;
                    let route = serde_json::to_value(&request.route)?;
                    revision == request.revision
                        && work["feed"] == feed
                        && work["parent"] == parent
                        && work["source"] == request.source
                        && work["target"]["capture"] == capture
                        && work["operation"]["route"] == route
                        && request.route.layout_revision == layout_revision
                        && Some(request.route.catalog_revision) == catalog_revision
                } else {
                    false
                };
                if accepted {
                    roles.insert(request.role, (capture.clone(), request.route.span.table_id));
                }
            }
        }
        for actor in response["spans"].as_array().into_iter().flatten() {
            if actor["feed"] != feed || actor["capture"] != capture {
                continue;
            }
            let Some(role) = actor["role"].as_str() else {
                continue;
            };
            // The accepted Create journal above is the authority for a
            // discovery actor; it has no data-delivery Work yet.
            if actor.get("schema").is_some() {
                continue;
            }
            if actor.get("merge").is_some() {
                if include_preparing
                    && crate::dispatcher::topology::merge::scheduled(
                        authority, &feed, parent, actor,
                    )
                    .await?
                {
                    let physical = actor["span"]["table_id"]
                        .as_i64()
                        .filter(|id| *id > 0)
                        .context("preparing merge has no physical table")?;
                    roles.insert(role.to_owned(), (capture.clone(), physical));
                }
                continue;
            }
            if !include_preparing
                && matches!(
                    actor["state"].as_str(),
                    Some("fenced" | "closing" | "stopped" | "preparing")
                )
            {
                continue;
            }
            let Some((bytes, revision)) = authority.assignment(role).await? else {
                continue;
            };
            let work: Value = serde_json::from_slice(&bytes).map_err(anyhow::Error::from)?;
            let routing = &response["routing"][&feed];
            // A confirmed physical instance can remain scheduled while its
            // next delivery assignment waits to be adopted. Delivery-ready
            // queries retain the exact revision checks below.
            let retained = include_preparing
                && actor["control_parent"].as_u64() == Some(parent)
                && routing["parent"].as_u64() == Some(parent)
                && routing["revision"].as_u64() == Some(barrier_revision)
                && routing["frozen"] == frozen
                && work["parent"]
                    .as_u64()
                    .is_some_and(|old| old > 0 && old <= parent)
                && registered_route(&plan, actor, &work, layout_revision, catalog_revision);
            let delivering = actor["revision"].as_u64() == Some(revision)
                && actor["layout_revision"].as_u64() == Some(layout_revision)
                && actor["catalog_revision"].as_u64() == catalog_revision
                && work["parent"].as_u64() == Some(parent)
                && work["routing"][2].as_u64() == Some(barrier_revision)
                && desired_route(actor, &work, layout_revision, catalog_revision);
            if (delivering || retained)
                && work["feed"] == feed
                && work["source"] == source.cluster_id
                && work["target"]["capture"] == capture
            {
                if let Some(hint_revision) = work["operation"]["route"]["hint_revision"].as_u64() {
                    if !authority
                        .assignments_unchanged(&[
                            (role.to_owned(), revision),
                            (
                                crate::dispatcher::hint(
                                    &feed,
                                    actor["table"]
                                        .as_i64()
                                        .context("SQL dispatcher has no logical table")?,
                                ),
                                hint_revision,
                            ),
                        ])
                        .await?
                    {
                        continue;
                    }
                }
                let physical = actor["span"]["table_id"]
                    .as_i64()
                    .filter(|id| *id > 0)
                    .context("SQL dispatcher has no physical table")?;
                roles.insert(role.to_owned(), (capture.clone(), physical));
            }
        }
    }
    if include_preparing && !plan.tables.is_empty() {
        if let Some((catalog_hash, _)) = catalog_assignment {
            let Some(catalog) =
                published_catalog(&source.config, &source.feed, &source.downstream).await?
            else {
                return Err(super::inventory::Changed("SQL").into());
            };
            if Sha256::digest(serde_json::to_vec(&catalog)?).to_vec() != catalog_hash {
                return Err(super::inventory::Changed("SQL").into());
            }
            include_scheduled_ranges(&feed, &plan, &catalog.tables()?, &mut roles)?;
        }
    }
    if !authority
        .assignments_unchanged(&[
            (crate::source::layout::key(&feed), layout_revision),
            (
                crate::span_sink::catalog_key(&feed),
                catalog_revision.unwrap_or(0),
            ),
            (feed, parent),
            (
                crate::dispatcher::topology::key(&source.feed),
                pending_revision,
            ),
            (crate::dispatcher::barrier(&source.feed), barrier_revision),
        ])
        .await?
    {
        return Err(super::inventory::Changed("SQL").into());
    }
    authority.check().await?;
    Ok(roles)
}

fn include_scheduled_ranges(
    feed: &str,
    plan: &Plan,
    tables: &[Table],
    roles: &mut BTreeMap<String, (String, i64)>,
) -> Result<()> {
    let slot = crate::dispatcher::slot(feed);
    for table in tables.iter().filter(|table| table.present()) {
        let Some(layout) = plan.layout(table) else {
            continue;
        };
        layout.validate(table)?;
        for replica in &layout.spans {
            let identity = crate::span_sink::identity(table.id, &replica.id, &replica.span);
            let role = format!("{slot}/span/{identity}");
            // Native inventory includes absent dispatchers. An empty node
            // keeps the range visible until its assigned actor is observed.
            roles
                .entry(role)
                .or_insert_with(|| (String::new(), replica.span.table_id));
        }
    }
    Ok(())
}

fn desired_route(
    actor: &Value,
    work: &Value,
    layout_revision: u64,
    catalog_revision: Option<u64>,
) -> bool {
    let route = &work["operation"]["route"];
    same_route(actor, work)
        && route["layout_revision"].as_u64() == Some(layout_revision)
        && catalog_revision
            .is_some_and(|revision| route["catalog_revision"].as_u64() == Some(revision))
}
fn same_route(actor: &Value, work: &Value) -> bool {
    let route = &work["operation"]["route"];
    route["capture"] == actor["capture"]
        && route["table"] == actor["table"]
        && route["replica"] == actor["id"]
        && route["span"] == actor["span"]
}
fn registered_route(
    plan: &Plan,
    actor: &Value,
    work: &Value,
    layout_revision: u64,
    catalog_revision: Option<u64>,
) -> bool {
    same_route(actor, work)
        && actor["table"].as_i64().is_some_and(|table| {
            match plan.tables.get(&table) {
                Some(layout) => layout.spans.iter().any(|replica| {
                    actor["id"] == replica.id
                        && actor["capture"] == replica.capture
                        && actor["span"] == json!(replica.span)
                }),
                // Default whole-table placement has no explicit Plan entry.
                // Retain its confirmed instance through a routing freeze only
                // while its canonical route still has the current revisions.
                None => desired_route(actor, work, layout_revision, catalog_revision),
            }
        })
}

fn moved<'a>(
    owners: impl IntoIterator<Item = (&'a str, i64)>,
    physical: &[i64],
    target: &str,
) -> bool {
    let mut counts = physical
        .iter()
        .map(|id| (*id, 0))
        .collect::<BTreeMap<_, usize>>();
    if counts.is_empty() {
        return false;
    }
    for (capture, table) in owners {
        if let Some(count) = counts.get_mut(&table) {
            if capture != target {
                return false;
            }
            *count += 1;
        }
    }
    counts.values().all(|count| *count == 1)
}

fn mq_moved(snapshot: &super::mq_inventory::Snapshot, physical: &[i64], target: &str) -> bool {
    moved(
        snapshot.tables.iter().flat_map(|(capture, tables)| {
            tables.iter().map(move |table| (capture.as_str(), *table))
        }),
        physical,
        target,
    )
}

// A TRUNCATE or DROP can retire the original task after Move was admitted.
// The native move operator finishes on task removal. Never confuse a missing
// initializing Source with retirement: require a complete, coherent current
// catalog and its observed physical inventory before releasing the wait.
fn mq_move_completed_after_catalog_change(
    snapshot: &super::mq_inventory::Snapshot,
    physical: &[i64],
    target: &str,
    current: &std::collections::BTreeSet<i64>,
) -> bool {
    if physical.is_empty() {
        return false;
    }
    let observed = snapshot
        .tables
        .values()
        .flatten()
        .copied()
        .filter(|id| *id != 0)
        .collect::<std::collections::BTreeSet<_>>();
    if &observed != current {
        return false;
    }
    let remaining = physical
        .iter()
        .copied()
        .filter(|id| current.contains(id))
        .collect::<Vec<_>>();
    remaining.is_empty() || mq_moved(snapshot, &remaining, target)
}

pub(super) async fn wait_moved(
    state: &Shared,
    id: &str,
    target: &str,
    physical: &[i64],
    intent: &(String, u64),
) -> Result<(), ApiError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        {
            let source = {
                let manager = state.lock().await;
                exists(&manager, id)?;
                if manager.manifest.feeds[id].state != "normal" {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "changefeed stopped during table move".into(),
                    ));
                }
                InventoryTarget::new(&manager, id)?
            };
            let authority = source
                .authority
                .as_ref()
                .context("coordinator has no authority")?;
            if !authority
                .assignments_unchanged(std::slice::from_ref(intent))
                .await?
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "table move was superseded".into(),
                ));
            }
            let complete =
                crate::dispatcher::topology::completed(authority, &source.feed, intent).await?;
            let observed = if source.config.span_sinks {
                snapshot(&source, false).await.map(|roles| {
                    moved(
                        roles
                            .values()
                            .map(|(capture, table)| (capture.as_str(), *table)),
                        physical,
                        target,
                    )
                })
            } else {
                // A committed MQ hint or layout does not prove that Source
                // has reopened on the target. Use the same live, fenced
                // inventory as /tables rather than returning on SQL drain.
                async {
                    let snapshot = mq_snapshot(&source, true).await?;
                    if mq_moved(&snapshot, physical, target) {
                        return Ok(true);
                    }
                    let current = target_catalog(&source)
                        .await?
                        .tables()?
                        .into_iter()
                        .filter(|table| table.present())
                        .flat_map(|table| table.physical)
                        .collect::<std::collections::BTreeSet<_>>();
                    let retired =
                        mq_move_completed_after_catalog_change(&snapshot, physical, target, &current);
                    if retired {
                        log::info!(
                            "waited table move observed durable physical task retirement feed={id} target={target} retired={:?}",
                            physical.iter().filter(|id| !current.contains(id)).collect::<Vec<_>>()
                        );
                    }
                    Ok(retired)
                }
                .await
            };
            let ready = match observed {
                Ok(ready) => ready,
                Err(error) => {
                    log::debug!("waiting for table move actors feed={id}: {error:#}");
                    false
                }
            };
            if complete
                && ready
                && authority
                    .assignments_unchanged(std::slice::from_ref(intent))
                    .await?
            {
                source.validate(state, id).await?;
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "target table dispatchers are still initializing".into(),
            ));
        }
        // The maintainer must be able to restart its routes and install the
        // target actors while this request waits for their real acknowledgement.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn tables(
    source: &InventoryTarget,
    mode: Option<&str>,
) -> Result<Json<Value>, ApiError> {
    let roles = if source.redo.is_some() {
        super::redo_spans::inventory(source, mode).await?
    } else {
        inventory(source, mode).await?
    };
    let mut nodes = BTreeMap::<String, Vec<i64>>::new();
    for (capture, physical) in roles.into_values() {
        // Keep one ID per dispatcher, including the trigger and split replicas.
        nodes.entry(capture).or_default().push(physical);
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

impl super::api_scope::BoundQuery for TableQuery {
    fn api_mut(&mut self) -> &mut ApiQuery {
        &mut self.api
    }
}
impl super::api_scope::BoundQuery for CountQuery {
    fn api_mut(&mut self) -> &mut ApiQuery {
        &mut self.api
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_membership_tracks_current_geometry_independently_of_old_delivery_revisions() {
        let actor = json!({"table":42,"id":"physical","capture":"origin","span":{"table_id":42,"start":[1],"end":[2]},"revision":10,"layout_revision":5,"catalog_revision":6});
        let mut work = json!({"operation":{"route":{"table":42,"replica":"physical","capture":"origin","span":actor["span"],"layout_revision":20,"catalog_revision":21}}});
        let mut plan: Plan = serde_json::from_value(json!({"tables":{"42":{"physical":[42],"spans":[{"id":"physical","capture":"origin","span":actor["span"]}]}}})).unwrap();
        assert!(desired_route(&actor, &work, 20, Some(21)));
        assert!(registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!desired_route(&actor, &work, 20, Some(22)));
        assert!(!desired_route(&actor, &work, 30, Some(22)));
        assert!(registered_route(&plan, &actor, &work, 30, Some(22)));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "other".into();
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "origin".into();
        work["operation"]["route"]["capture"] = json!("other");
        assert!(!desired_route(&actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        work["operation"]["route"]["capture"] = json!("origin");
        work["operation"]["route"]["span"]["end"] = json!([3]);
        assert!(!desired_route(&actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!desired_route(&actor, &work, 20, None));
        work["operation"]["route"]["span"] = actor["span"].clone();
        plan.tables.clear();
        assert!(registered_route(&plan, &actor, &work, 20, Some(21)));
        assert!(!registered_route(&plan, &actor, &work, 30, Some(22)));
    }
    #[test]
    fn move_ack_waits_for_every_physical_dispatcher_on_the_target() {
        let mut roles = BTreeMap::from([("trigger".into(), ("maintainer".into(), 0))]);
        let ready = |roles: &BTreeMap<String, (String, i64)>, physical: &[i64]| {
            moved(
                roles
                    .values()
                    .map(|(capture, table)| (capture.as_str(), *table)),
                physical,
                "target",
            )
        };
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("first".into(), ("target".into(), 11));
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("second".into(), ("old".into(), 12));
        assert!(!ready(&roles, &[11, 12]));
        roles.insert("second".into(), ("target".into(), 12));
        assert!(ready(&roles, &[11, 12]));
        roles.insert("unrelated".into(), ("old".into(), 99));
        assert!(ready(&roles, &[11, 12]));
        roles.insert("duplicate".into(), ("target".into(), 11));
        assert!(!ready(&roles, &[11, 12]));
        assert!(!ready(&roles, &[]));
    }
    #[test]
    fn mq_move_ack_waits_for_live_source_owners_not_just_the_intent() {
        // Original move_table/kafka observed table 116 on its old capture
        // immediately after the waiting move API had returned HTTP success.
        let mut snapshot = super::super::mq_inventory::Snapshot {
            count: 3,
            tables: BTreeMap::from([
                ("maintainer".into(), vec![114, 0]),
                ("old".into(), vec![116]),
            ]),
        };
        assert!(!mq_moved(&snapshot, &[116], "target"));
        snapshot.tables.insert("target".into(), vec![116]);
        assert!(!mq_moved(&snapshot, &[116], "target"));
        snapshot.tables.remove("old");
        assert!(mq_moved(&snapshot, &[116], "target"));
        assert!(!mq_moved(&snapshot, &[116, 117], "target"));
        snapshot.tables.get_mut("target").unwrap().push(117);
        assert!(mq_moved(&snapshot, &[116, 117], "target"));
    }
    #[test]
    fn mq_waited_move_accepts_durable_truncate_retirement_but_not_missing_live_range() {
        use std::collections::BTreeSet;
        let mut snapshot = super::super::mq_inventory::Snapshot {
            count: 3,
            tables: BTreeMap::from([
                ("origin".into(), vec![0]),
                ("target".into(), vec![118]),
                ("other".into(), vec![116]),
            ]),
        };
        // TRUNCATE replaced 114 by 118 after the original move was admitted.
        let current = BTreeSet::from([116, 118]);
        assert!(!mq_moved(&snapshot, &[114], "target"));
        assert!(mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &current
        ));
        // An unobserved existing table is not a retirement.
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &BTreeSet::from([114, 116, 118])
        ));
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114, 116],
            "target",
            &current
        ));
        snapshot.tables.remove("other");
        snapshot.tables.get_mut("target").unwrap().push(116);
        assert!(mq_move_completed_after_catalog_change(
            &snapshot,
            &[114, 116],
            "target",
            &current
        ));
        // A stale owner from the earlier catalog must invalidate readback.
        snapshot.tables.get_mut("origin").unwrap().push(114);
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[114],
            "target",
            &current
        ));
        assert!(!mq_move_completed_after_catalog_change(
            &snapshot,
            &[],
            "target",
            &current
        ));
    }

    #[test]
    fn scheduled_inventory_keeps_a_split_range_visible_until_its_actor_is_observed() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let feed = "7:managed:controller:f";
        let mut layout = whole(&table, "origin");
        let left = &mut layout.spans[0];
        let mut right = left.clone();
        let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
        left.span.end = middle.clone();
        right.id = "second".into();
        right.span.start = middle;
        let role = |r: &Replica| {
            format!(
                "{}/span/{}",
                crate::dispatcher::slot(feed),
                crate::span_sink::identity(table.id, &r.id, &r.span)
            )
        };
        let left_role = role(left);
        let right_role = role(&right);
        layout.spans.push(right);
        let mut plan = Plan::default();
        plan.tables.insert(table.id, layout);
        let mut roles = BTreeMap::from([(left_role.clone(), ("origin".into(), table.id))]);
        include_scheduled_ranges(feed, &plan, std::slice::from_ref(&table), &mut roles).unwrap();
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[&left_role], ("origin".into(), table.id));
        assert_eq!(roles[&right_role], (String::new(), table.id));

        roles.insert(right_role.clone(), ("target".into(), table.id));
        include_scheduled_ranges(feed, &plan, std::slice::from_ref(&table), &mut roles).unwrap();
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[&right_role], ("target".into(), table.id));

        roles.clear();
        plan.tables.get_mut(&table.id).unwrap().physical[0] += 1;
        include_scheduled_ranges(feed, &plan, &[table], &mut roles).unwrap();
        assert!(roles.is_empty());
    }

    #[test]
    fn merge_prefers_neighboring_owners_and_never_crosses_physical_tables() {
        let replica = |id: &str, capture: &str, table_id, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id,
                start: vec![start],
                end: vec![end],
            },
        };
        let mut layout = Layout {
            physical: vec![1, 2],
            spans: vec![
                replica("a", "first", 1, 0, 1),
                replica("b", "second", 1, 1, 2),
                replica("c", "second", 1, 2, 3),
                replica("partition", "second", 2, 3, 4),
            ],
        };
        assert!(merge(&mut layout).is_some());
        assert_eq!(layout.spans.len(), 3);
        assert_eq!(layout.spans[0].id, "a");
        assert_eq!(layout.spans[1].capture, "second");
        assert_eq!(layout.spans[1].span.start, vec![1]);
        assert_eq!(layout.spans[1].span.end, vec![3]);
        assert!(merge(&mut layout).is_some());
        assert_eq!(layout.spans[0].capture, "first");
        assert!(merge(&mut layout).is_none());
        assert_eq!(layout.spans[1].id, "partition");
    }
}
