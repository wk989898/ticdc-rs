//! Redo SQL topology changes drain old SQL generations before publishing new
//! geometries. Capture/log placement remains an independent namespace.
use super::*;
use crate::source::layout::{Layout, Plan, Replica};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    revision: u64,
    table_id: i64,
    spans: Option<Vec<Replica>>,
}

async fn catalog(manager: &Manager, id: &str) -> Result<(String, crate::catalog::Catalog)> {
    let redo = manager
        .redo(id)?
        .context("SQL replay spans require managed redo")?;
    let meta = crate::redo::managed::meta(&redo.location, &redo.owner)
        .await?
        .context("redo archive is initializing")?;
    ensure!(
        meta.capture["cluster_id"].as_u64() == Some(manager.manifest.binding.cluster_id),
        "redo source cluster changed"
    );
    Ok((
        crate::redo::ranges::feed(&redo.owner, &meta.id),
        serde_json::from_value(meta.capture["catalog"].clone())?,
    ))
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
    let (feed, _) = catalog(&manager, &id).await?;
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("coordinator has no authority")?;
    let (plan, revision) = Plan::load(authority, &feed).await?;
    Ok(Json(
        json!({"replay_feed":feed,"revision":revision,"plan":plan}),
    ))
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
    if manager.manifest.feeds[&id].state != "normal" {
        return Err(bad("SQL replay spans require an active feed"));
    }
    let (feed, catalog) = catalog(&manager, &id).await?;
    let authority = manager
        .base
        .authority
        .clone()
        .context("coordinator has no authority")?;
    let (mut plan, revision) = Plan::load(&authority, &feed).await?;
    if request.revision != revision {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "SQL replay layout revision changed".into(),
        ));
    }
    let table = catalog
        .tables()?
        .into_iter()
        .find(|t| t.id == request.table_id && t.present())
        .ok_or_else(|| bad("table is absent from the published redo catalog"))?;
    if let Some(spans) = request.spans {
        let layout = Layout {
            physical: table.physical.clone(),
            spans,
        };
        layout.validate(&table).map_err(bad)?;
        let captures = authority.captures().await?;
        if !layout
            .spans
            .iter()
            .all(|r| captures.iter().any(|(id, _)| id == &r.capture))
        {
            return Err(bad("SQL replay target capture is absent"));
        }
        plan.tables.insert(table.id, layout);
    } else {
        plan.tables.remove(&table.id);
    }
    // Do not stop independent capture merely to discover an unavailable SQL
    // endpoint. The second, strict fence below also covers loss during drain.
    manager
        .connect(&id)
        .await?
        .close()
        .await
        .map_err(anyhow::Error::from)?;
    manager.quiesce_replay_ranges(&id).await?;
    let revision = plan.commit(&authority, &feed, revision).await?;
    manager.launch(&id, None).await?;
    Ok(Json(
        json!({"replay_feed":feed,"revision":revision,"plan":plan}),
    ))
}
