//! Recoverable selection replacement for an already owned file dataset.
use super::*;
use sqlx::Connection;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScopeUpdate {
    version: u8,
    pub(crate) spec: Spec,
    owner: group::Owner,
    format: String,
    change: group::ScopeChange,
}

impl Storage {
    pub(crate) async fn plan_scope_update(
        spec: &Spec,
        feed: &str,
        before: &ShareScope,
        after: &ShareScope,
        down: &mut sqlx::MySqlConnection,
        authority: &crate::presence::Authority,
    ) -> Result<Option<ScopeUpdate>> {
        let Some(group) = FileGroup::open(spec).await? else {
            return Ok(None);
        };
        authority.check().await?;
        let token: Option<String> = sqlx::query_scalar(
            "SELECT CAST(dataset AS CHAR) FROM tidb_cdc.storage_feeds WHERE feed=?",
        )
        .bind(feed)
        .fetch_optional(&mut *down)
        .await?;
        let replacement = uuid::Uuid::new_v4().simple().to_string();
        let change = Self::mutate_group(&group.store, Some(spec.timeout()), None, |state| {
            state.validate(&group.owner, &group.format)?;
            state.plan_scope_change(
                &group.owner,
                feed,
                token.as_deref(),
                before,
                after,
                &replacement,
                authority.coordinator_epoch,
            )
        })
        .await?
        .context("storage dataset membership disappeared")?;
        authority.check().await?;
        Ok(Some(ScopeUpdate {
            version: 1,
            spec: spec.clone(),
            owner: group.owner,
            format: group.format,
            change,
        }))
    }

    pub(crate) async fn apply_scope_update(
        update: &ScopeUpdate,
        feed: &str,
        down: &mut sqlx::MySqlConnection,
        authority: &crate::presence::Authority,
    ) -> Result<()> {
        let group = FileGroup::open(&update.spec)
            .await?
            .context("storage dataset disappeared during scope update")?;
        ensure!(
            update.version == 1 && group.owner == update.owner && group.format == update.format,
            "storage dataset identity or format changed during scope update"
        );
        authority.check().await?;
        let mut tx = down.begin().await?;
        let token: Option<String> = sqlx::query_scalar(
            "SELECT CAST(dataset AS CHAR) FROM tidb_cdc.storage_feeds WHERE feed=? FOR UPDATE",
        )
        .bind(feed)
        .fetch_optional(&mut *tx)
        .await?;
        if let group::ScopeChange::Member {
            old_token,
            new_token,
            ..
        } = &update.change
        {
            ensure!(
                token
                    .as_ref()
                    .is_some_and(|token| token == old_token || token == new_token),
                "storage SQL scope update was superseded"
            );
        }
        group
            .update(|state| {
                state.apply_scope_change(
                    &group.owner,
                    feed,
                    &update.change,
                    authority.coordinator_epoch,
                )
            })
            .await?;
        crate::failpoints::value("ticdc-rs/server/StorageScopeAfterFile").await;
        authority.check().await?;
        if let group::ScopeChange::Member { new_token, .. } = &update.change {
            sqlx::query("UPDATE tidb_cdc.storage_feeds SET dataset=? WHERE feed=?")
                .bind(new_token)
                .bind(feed)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        crate::failpoints::value("ticdc-rs/server/StorageScopeAfterSQL").await;
        authority.check().await
    }
}
