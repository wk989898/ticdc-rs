use super::*;
use std::sync::atomic::Ordering;

pub(super) async fn get(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ApiQuery>,
) -> std::result::Result<Json<Value>, PreflightError> {
    query(&q).map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error.1))?;
    if !crate::native_create::valid_id(&id) {
        return Err(PreflightError::new(
            "CDC:ErrAPIInvalidParam",
            "invalid changefeed_id",
        ));
    }
    let missing = || {
        PreflightError::new(
            "CDC:ErrChangeFeedNotExists",
            format!("[CDC:ErrChangeFeedNotExists]changefeed {id} not exists"),
        )
    };
    let id = {
        let manager = state.lock().await;
        manager
            .api_id(&q, &id)
            .map_err(|error| PreflightError::new("CDC:ErrAPIInvalidParam", error.1))?
    };
    let (pd_url, source, tls) = {
        let manager = state.lock().await;
        manager.manifest.feeds.get(&id).ok_or_else(missing)?;
        (
            manager.base.pd.clone(),
            manager.manifest.binding.cluster_id,
            manager.base.tls.clone(),
        )
    };
    // Use the PD physical clock, as native synced does. A local wall clock
    // cannot substitute for an unavailable PD service.
    let now = clock(&pd_url, source, &tls).await?;

    let manager = state.lock().await;
    let entry = manager.manifest.feeds.get(&id).ok_or_else(missing)?;
    let start = entry.start_ts.unwrap_or(0);
    let stats = manager.stats.get(&id).cloned();
    let delivery = manager
        .placements
        .get(&id)
        .and_then(|placement| placement.delivery())
        .unwrap_or_else(|| {
            manager
                .delivery
                .get(&id)
                .map_or(Value::Null, |delivery| delivery.snapshot())
        });
    let cached_checkpoint = if entry.redo.is_some() {
        delivery["checkpoint_tso"].as_u64()
    } else {
        stats
            .as_ref()
            .map(|stats| stats.sink_checkpoint_ts.load(Ordering::Relaxed))
    }
    .filter(|ts| *ts != 0)
    .unwrap_or(start);
    let cached_last = delivery["last_synced_tso"].as_u64().unwrap_or(0).max(
        stats
            .as_ref()
            .map_or(0, |stats| stats.last_synced_ts.load(Ordering::Relaxed)),
    );
    let cached_last = cached_last.max(manager.coordinator_last_synced(&id));
    let source_resolved = stats
        .as_ref()
        .map_or(0, |stats| stats.source_resolved_ts.load(Ordering::Relaxed));
    let replica = entry
        .native
        .as_ref()
        .map(|native| native.replica.clone())
        .unwrap_or(Value::Null);

    let native_sql = manager.config(&id).native_sql();
    let redo = manager.redo(&id)?;
    let key = manager.key(&id);
    let downstream = entry.downstream(&manager.base.downstream).to_owned();
    let coordinator_checkpoint = (entry.native.is_some() || manager.base.authority.is_some())
        .then(|| manager.coordinator_checkpoint(&id));
    drop(manager);

    let durable = tokio::time::timeout(Duration::from_secs(3), async {
        if native_sql {
            return Ok((cached_checkpoint, cached_last));
        }
        let _permit = observation::STATUS_QUERIES.acquire().await?;
        let archive = if let Some(redo) = &redo {
            match delivery["archive_id"].as_str() {
                Some(id) => Some(id.to_owned()),
                None => crate::redo::managed::meta(&redo.location, &redo.owner)
                    .await?
                    .map(|meta| meta.id),
            }
        } else {
            None
        };
        let mut down = crate::sql_sink::connect(&downstream).await?;
        let checkpoint = if redo.is_some() {
            if let Some(archive) = &archive {
                checkpoint(
                    &mut down,
                    "SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?",
                    archive,
                    start,
                )
                .await?
            } else {
                start
            }
        } else {
            checkpoint(
                &mut down,
                "SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?",
                &key,
                start,
            )
            .await?
        };
        let owner = archive
            .map(|id| format!("redo:managed:{id}"))
            .unwrap_or(key);
        let last = crate::synced_status::last(&mut down, &owner).await?;
        down.close().await?;
        Ok::<_, anyhow::Error>((checkpoint, last))
    })
    .await;
    let (checkpoint, last) = match durable {
        Ok(Ok(value)) => value,
        error => {
            // The coordinator can still report its last acknowledged status
            // when the sink is unavailable. It never advances that evidence
            // from the source clock or the source resolved watermark.
            log::warn!(
                "synced status uses acknowledged progress after sink observation failure: {}",
                mask_description_uri(&format!("{error:?}"), &downstream)
            );
            (cached_checkpoint, cached_last)
        }
    };
    let checkpoint = coordinator_checkpoint.unwrap_or(checkpoint);
    let last = last.max(cached_last);
    if let Some(stats) = stats {
        stats.last_synced_ts.fetch_max(last, Ordering::Relaxed);
    }
    Ok(Json(
        crate::synced_status::response(
            now,
            checkpoint,
            source_resolved,
            last,
            crate::synced_status::Intervals::from_replica(&replica),
        )
        .map_err(|_| PreflightError::new("CDC:ErrAPIInvalidParam", "invalid synced timestamp"))?,
    ))
}

pub(super) async fn clock(
    pd_url: &str,
    source: u64,
    tls: &crate::tls::Transport,
) -> std::result::Result<i64, PreflightError> {
    let (now, _) = tokio::time::timeout(Duration::from_secs(6), async {
        let mut pd = Pd::connect_with(pd_url, tls.clone()).await?;
        ensure!(
            pd.cluster_id == source,
            "PD clock belongs to a different Source cluster"
        );
        pd.tso().await
    })
    .await
    .map_err(|_| pd_error())?
    .map_err(|_| pd_error())?;
    Ok(now)
}

pub(super) fn pd_error() -> PreflightError {
    PreflightError::new(
        "CDC:ErrPDEtcdAPIError",
        "[CDC:ErrPDEtcdAPIError]etcd api call error%!(EXTRA string=fail to get ts from pd client)",
    )
}

async fn checkpoint(
    down: &mut MySqlConnection,
    query: &str,
    key: &str,
    initial: u64,
) -> Result<u64> {
    match sqlx::query_scalar(query)
        .bind(key)
        .fetch_optional(down)
        .await
    {
        Ok(checkpoint) => Ok(checkpoint.unwrap_or(initial)),
        Err(sqlx::Error::Database(error))
            if error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|error| matches!(error.number(), 1049 | 1146)) =>
        {
            Ok(initial)
        }
        Err(error) => Err(error.into()),
    }
}
