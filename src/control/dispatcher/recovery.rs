//! Two independent SQL drains retain each role's original admission protocol.
use super::*;

pub(super) async fn drain(
    down: &mut sqlx::MySqlConnection,
    parent: &Authority,
    roles: &[String],
    source: u64,
) -> Result<()> {
    for role in roles {
        let mut admission = parent.admit(role).await?;
        let result = async {
            // Burn the old SQL epoch and cached Work independently per role.
            let fence = admission
                .authority
                .assign(role, b"{\"guard\":true}".to_vec(), &parent.capture_id)
                .await?;
            crate::sql_session::claim(down, Some(&fence), role, Some(source)).await?;
            crate::sql_session::release(down, role).await
        }
        .await;
        admission.close().await;
        result?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "recovery/recovery_test.rs"]
mod tests;
