//! Finish acknowledgements made under the old selection before replacing it.
use super::{native_config::Update, *};

impl Update<'_> {
    pub(super) async fn settle_selection(&self) -> Result<(), ApiError> {
        let config = self.fenced_config().await?;
        settle(
            config,
            self.id,
            &self.key,
            self.cluster,
            self.entry.filter.clone(),
        )
        .await?;
        Ok(())
    }
}

async fn settle(
    mut config: Config,
    id: &str,
    feed: &str,
    cluster: u64,
    filter: Option<crate::filter::Spec>,
) -> Result<()> {
    if config.native_sql() {
        let _down = lifecycle::connect_mutating(&config, feed, cluster).await?;
        if let Some(state) = crate::catalog::native::read(&config, feed).await? {
            ensure!(
                state.pending.is_none(),
                "selection change must wait for unfinished DDL"
            );
        }
        return Ok(());
    }
    crate::dispatcher::recover(&config, feed, cluster).await?;
    let mut down = lifecycle::connect_mutating(&config, feed, cluster).await?;
    // A pause may finish before the first worker creates its SQL catalog.
    // Initialize metadata under the mutating session before reading it.
    crate::worker::metadata(&mut down).await?;
    let checkpoint: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut down)
            .await?;
    let through: Option<u64> = sqlx::query_scalar(
        "SELECT MAX(ts) FROM (SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? \
         UNION ALL SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? \
         UNION ALL SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? \
         UNION ALL SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?) acknowledged",
    )
    .bind(feed)
    .bind(feed)
    .bind(feed)
    .bind(feed)
    .fetch_one(&mut down)
    .await?;
    down.close().await?;
    let Some((checkpoint, through)) = drain_frontier(checkpoint, through)? else {
        return Ok(());
    };
    let confirmed = config.recovery_checkpoint(feed, checkpoint).await?;
    if confirmed >= through {
        return Ok(());
    }
    config.target_ts = through;
    let engine = Engine::open(config.clone(), filter, feed.to_owned(), None).await?;
    let (_stop, control) = Control::new(config.upstream.clone());
    let stats = control.stats.clone();
    match engine.run(control, None).await {
        Ok(()) => {}
        Err(error) if error.is::<crate::worker::Finished>() => {}
        Err(error) => return Err(error),
    }
    let actual = stats
        .sink_checkpoint_ts
        .load(std::sync::atomic::Ordering::Relaxed);
    ensure!(
        actual >= through,
        "selection drain did not cover acknowledged SQL progress"
    );
    let mut down = lifecycle::connect_mutating(&config, feed, cluster).await?;
    let (_, catalog) = crate::catalog::load(&mut down, feed).await?;
    crate::catalog::align_barrier(&mut down, feed, &catalog, actual, config.authority.as_ref())
        .await?;
    log::info!("selection update drained changefeed={id} checkpoint={checkpoint} through={actual}");
    Ok(())
}

// No checkpoint and no acknowledgement is a new feed. An orphaned receipt
// must never be discarded as if the feed had not written anything.
fn drain_frontier(checkpoint: Option<u64>, through: Option<u64>) -> Result<Option<(u64, u64)>> {
    match (checkpoint, through) {
        (None, None) => Ok(None),
        (Some(checkpoint), Some(through)) if through >= checkpoint => {
            Ok((through > checkpoint).then_some((checkpoint, through)))
        }
        _ => bail!("selection acknowledgements require a consistent root SQL checkpoint"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_drain_distinguishes_a_new_feed_from_orphaned_acknowledgements() {
        assert_eq!(drain_frontier(None, None).unwrap(), None);
        assert_eq!(drain_frontier(Some(0), Some(0)).unwrap(), None);
        assert_eq!(drain_frontier(Some(10), Some(10)).unwrap(), None);
        assert_eq!(drain_frontier(Some(10), Some(12)).unwrap(), Some((10, 12)));
        for (checkpoint, through) in [
            (None, Some(0)),
            (None, Some(10)),
            (Some(10), None),
            (Some(10), Some(9)),
        ] {
            assert!(drain_frontier(checkpoint, through).is_err());
        }
    }
}
