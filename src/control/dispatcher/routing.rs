//! One serialized SQL drain for API and maintainer routing changes.
use super::*;

pub(crate) async fn finish_move(config: &Config, feed: &str, source: u64) -> Result<()> {
    let Some(authority) = config.authority.as_ref() else {
        return Ok(());
    };
    topology::merge::cancel_lost(authority, feed).await?;
    let key = barrier(feed);
    if topology::waiting(authority, feed).await?
        && authority
            .assignment(&key)
            .await?
            .is_none_or(|(value, _)| value != b"true")
    {
        authority
            .assign(&key, b"true".to_vec(), &authority.capture_id)
            .await?;
    }
    if authority
        .assignment(&key)
        .await?
        .is_none_or(|(v, _)| v != b"true")
    {
        return Ok(());
    }
    // API and maintainer can observe the same interrupted move. Recheck after
    // acquiring the shared drain gate, before replacing SQL role epochs.
    let mut admission = authority.admit(&format!("{key}/drain")).await?;
    let result = async {
        let authority = &admission.authority;
        let Some((active, revision)) = authority.assignment(&key).await? else {
            return Ok(());
        };
        if active != b"true" {
            return Ok(());
        }
        let Some(ready) = topology::poll(authority, feed).await? else {
            return Ok(());
        };
        let bound = authority.bind_assignment(&key, revision).await?;
        let guard = bound
            .assign(
                &slot(feed),
                b"{\"guard\":true}".to_vec(),
                &authority.capture_id,
            )
            .await?;
        let mut down = tokio::time::timeout(
            Duration::from_secs(3),
            crate::sql_sink::connect(&config.downstream),
        )
        .await??;
        crate::configure_session(&mut down).await?;
        if config.native_sql() {
            crate::catalog::native::drain(&mut down, &guard, feed).await?;
        } else {
            crate::sql_session::claim(
                &mut down,
                Some(&guard),
                &slot(feed),
                config.mq.is_none().then_some(source),
            )
            .await?;
            if config.mq.is_some() {
                crate::sql_session::claim(&mut down, Some(&guard), &registry(feed), None).await?;
            } else {
                let mut fenced = config.clone();
                fenced.authority = Some(guard.clone());
                recover_parallel(&fenced, feed, source).await?;
                recover_spans(&fenced, feed, source).await?;
                crate::worker::cancel_stale_ddl(&mut down, feed, Some(&guard)).await?;
            }
        }
        down.close().await?;
        if config.mq.is_some() {
            crate::failpoints::value("ticdc-rs/server/MQTopologyAfterDrain")
                .await;
        }
        let _layout = authority.admit(&crate::source::layout::key(feed)).await?;
        ready.commit(feed).await?;
        if config.mq.is_some() {
            crate::failpoints::value("ticdc-rs/server/MQTopologyAfterCommit")
                .await;
        }
        // The result is intentionally unused after changing its own compare.
        bound
            .assign(&key, b"false".to_vec(), &authority.capture_id)
            .await?;
        topology::release(authority, feed).await?;
        Ok(())
    }
    .await;
    admission.close().await;
    result
}

/// A closed routing barrier already has a serialized recovery owner. Wait
/// before reopening SQL; its drain must finish before normal recovery starts.
pub(crate) async fn wait_routing(
    config: &Config,
    feed: &str,
    pd: &mut crate::source::Pd,
    control: &mut Control,
) -> Result<()> {
    let Some(authority) = config.authority.as_ref() else {
        return Ok(());
    };
    let mut stopped = control.stop_receiver();
    let wait = async {
        let mut polls = 0u64;
        loop {
            authority.check().await?;
            if authority
                .assignment(&barrier(feed))
                .await?
                .is_none_or(|(value, _)| value != b"true")
            {
                if polls > 0 {
                    log::info!(
                        "routing drain completed before SQL recovery feed={feed} polls={polls}"
                    );
                }
                return Ok(());
            }
            if polls == 0 {
                log::info!("wait for routing drain before SQL recovery feed={feed}");
            }
            polls = polls.saturating_add(1);
            let checkpoint = control
                .stats
                .sink_checkpoint_ts
                .load(std::sync::atomic::Ordering::Relaxed);
            if checkpoint > 0 {
                control.maintain(pd, feed, checkpoint).await?;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! { biased;
        _ = crate::presence::fenced(&mut stopped) => Err(crate::worker::Stopped.into()),
        result = wait => result,
    }
}
