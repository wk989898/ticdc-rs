//! Selection replacement for a stopped, initialized broker-topic member.
//! The manifest records the transition before this SQL state is changed.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScopeUpdate {
    version: u8,
    pub(crate) spec: crate::mq::Spec,
    owner: Owner,
    format: String,
    change: crate::storage::group::ScopeChange,
}

pub(crate) async fn plan_scope_update(
    spec: &crate::mq::Spec,
    feed: &str,
    before: &Scope,
    after: &Scope,
    down: &mut MySqlConnection,
    authority: &crate::presence::Authority,
) -> Result<Option<ScopeUpdate>> {
    authority.check().await?;
    let Some((kind, namespace, name)) = bound_topic(down, spec, feed).await? else {
        return Ok(None);
    };
    let id = Topic {
        kind,
        namespace: &namespace,
        name,
    }
    .id();
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    let Some(record) = Record::locked(&mut tx, &id).await? else {
        tx.commit().await?;
        return Ok(None);
    };
    let Some(token) = record.state.member_token(feed) else {
        tx.commit().await?;
        return Ok(None);
    };
    let format =
        shared_topic_format(spec)?.context("broker topic format is no longer shareable")?;
    ensure!(
        format == record.format,
        "broker topic format changed during scope update"
    );
    let change = record.state.plan_scope_change(
        &record.owner,
        feed,
        Some(token),
        before,
        after,
        &uuid::Uuid::new_v4().simple().to_string(),
        authority.coordinator_epoch,
    )?;
    tx.commit().await?;
    authority.check().await?;
    Ok(Some(ScopeUpdate {
        version: 1,
        spec: spec.clone(),
        owner: record.owner,
        format,
        change,
    }))
}

pub(crate) async fn apply_scope_update(
    update: &ScopeUpdate,
    feed: &str,
    down: &mut MySqlConnection,
    authority: &crate::presence::Authority,
) -> Result<()> {
    authority.check().await?;
    ensure!(
        update.version == 1,
        "unsupported broker scope update version"
    );
    let (kind, namespace, name) = bound_topic(down, &update.spec, feed)
        .await?
        .context("broker binding disappeared during scope update")?;
    let id = Topic {
        kind,
        namespace: &namespace,
        name,
    }
    .id();
    ensure!(
        id == update.owner.dataset,
        "broker topic identity changed during scope update"
    );
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    let mut record = Record::locked(&mut tx, &id)
        .await?
        .context("broker topic group disappeared during scope update")?;
    ensure!(
        record.owner == update.owner && record.format == update.format,
        "broker topic owner or format changed during scope update"
    );
    record.state.apply_scope_change(
        &record.owner,
        feed,
        &update.change,
        authority.coordinator_epoch,
    )?;
    record.save(&mut tx).await?;
    authority.check().await?;
    tx.commit().await?;
    crate::failpoints::value("ticdc-rs/server/BrokerScopeAfterSQL").await;
    authority.check().await
}
