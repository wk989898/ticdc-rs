//! TiDB implements a named lock with a separate transaction. During a burst
//! we can keep that transaction on its original socket between adjacent span
//! deliveries. Never lend this socket to a generic pool user while locked.
use super::{Connection, MySqlConnection, OwnedSemaphorePermit, Pool};
use crate::{catalog::native, presence::Authority};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

const IDLE: Duration = Duration::from_millis(100);
const HOLD: Duration = Duration::from_millis(500);

pub(super) struct Parked {
    key: String,
    role: String,
    revision: u64,
    since: Instant,
    expires: Instant,
    socket: MySqlConnection,
    permit: OwnedSemaphorePermit,
}

impl Parked {
    async fn unlock(&mut self) -> sqlx::Result<()> {
        native::unlock(&mut self.socket, &self.key)
            .await
            .map_err(|e| sqlx::Error::Protocol(format!("release idle SQL lane: {e:#}")))
    }

    pub(super) async fn close(mut self) -> sqlx::Result<()> {
        self.unlock().await?;
        self.socket.close().await
    }

    pub(super) async fn release(mut self, pool: &Arc<Pool>) -> sqlx::Result<()> {
        self.unlock().await?;
        pool.put(self.socket, self.permit).await
    }
}

fn expiry(since: Instant, now: Instant) -> Option<Instant> {
    let deadline = since + HOLD;
    (now < deadline).then_some(deadline.min(now + IDLE))
}

fn owns_lock(id: u64, owner: Option<u64>) -> bool {
    id > 1 && owner == Some(id)
}

fn can_park(capacity: u64, available: usize, parked: usize) -> bool {
    available > 0 && parked < (capacity as usize / 4).min(8)
}

impl Pool {
    pub(crate) async fn resume_lane(
        self: &Arc<Self>,
        authority: &Authority,
        feed: &str,
        role: &str,
        revision: u64,
        source: Option<u64>,
    ) -> anyhow::Result<Option<(MySqlConnection, OwnedSemaphorePermit, u64, Instant)>> {
        let key = native::lane(feed, role);
        let mut parked = {
            let mut lanes = self.native_lanes.lock().unwrap();
            let Some(i) = lanes.iter().position(|p| p.key == key) else {
                return Ok(None);
            };
            lanes.swap_remove(i)
        };
        if parked.role != role || parked.revision != revision || Instant::now() >= parked.expires {
            if let Err(error) = parked.release(self).await {
                log::warn!("discarding expired native SQL lane: {error}");
            }
            return Ok(None);
        }

        // This is a hint only. A replacement server or a dead socket must
        // take the full claim path. TiDB can report 1 for another session's
        // lock, so a nonzero IS_USED_LOCK by itself is insufficient.
        authority.check_dml().await?;
        let observed: sqlx::Result<(u64, Option<u64>)> =
            sqlx::query_as("SELECT CONNECTION_ID(),CAST(IS_USED_LOCK(?) AS UNSIGNED)")
                .bind(crate::sql_session::name(&key))
                .fetch_one(&mut parked.socket)
                .await;
        let Ok((id, owner)) = observed else {
            return Ok(None);
        };
        if !owns_lock(id, owner) {
            return Ok(None);
        }
        if let Some(source) = source {
            crate::resume::check_target(&mut parked.socket, source).await?;
        }
        authority.check().await?;
        log::debug!(
            "reused native SQL lane revision={revision} connection={id} lock={}",
            crate::sql_session::name(&key)
        );
        Ok(Some((parked.socket, parked.permit, id, parked.since)))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn finish_lane(
        self: &Arc<Self>,
        mut socket: MySqlConnection,
        permit: OwnedSemaphorePermit,
        feed: &str,
        role: &str,
        revision: u64,
        since: Option<Instant>,
    ) -> anyhow::Result<()> {
        let key = native::lane(feed, role);
        if let Some((since, expires)) =
            since.and_then(|s| expiry(s, Instant::now()).map(|at| (s, at)))
        {
            let mut lanes = self.native_lanes.lock().unwrap();
            // Retain the actual permit, and leave capacity for unrelated
            // spans. Never park in small or saturated pools.
            if socket.server_version_text().contains("TiDB")
                && !self.slots.is_closed()
                && can_park(self.capacity, self.slots.available_permits(), lanes.len())
            {
                lanes.push(Parked {
                    key: key.clone(),
                    role: role.to_owned(),
                    revision,
                    since,
                    expires,
                    socket,
                    permit,
                });
                let weak = Arc::downgrade(self);
                tokio::spawn(async move {
                    tokio::time::sleep_until(expires).await;
                    let Some(pool) = weak.upgrade() else { return };
                    let entry = {
                        let mut lanes = pool.native_lanes.lock().unwrap();
                        let Some(i) = lanes
                            .iter()
                            .position(|p| p.key == key && p.expires <= Instant::now())
                        else {
                            return;
                        };
                        lanes.swap_remove(i)
                    };
                    if let Err(error) = entry.release(&pool).await {
                        // Drop both the physical connection and the permit.
                        log::warn!("retiring idle native SQL lane: {error}");
                    } else {
                        log::debug!(
                            "released idle native SQL lane revision={revision} lock={}",
                            crate::sql_session::name(&key)
                        );
                    }
                });
                return Ok(());
            }
        }
        native::unlock(&mut socket, &key).await?;
        self.put(socket, permit).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuous_use_cannot_extend_the_original_lane_deadline() {
        let start = Instant::now();
        assert_eq!(expiry(start, start), Some(start + IDLE));
        let just_before = start + HOLD - Duration::from_millis(1);
        assert_eq!(expiry(start, just_before), Some(start + HOLD));
        assert_eq!(expiry(start, start + HOLD), None);
        assert_eq!(expiry(start, start + HOLD + IDLE), None);
    }

    #[test]
    fn a_foreign_or_ambiguous_lock_cannot_be_reused() {
        assert!(owns_lock(27, Some(27)));
        for other in [None, Some(0), Some(1), Some(26)] {
            assert!(!owns_lock(27, other));
        }
        assert!(!owns_lock(1, Some(1)));
        assert!(!owns_lock(0, Some(0)));
    }

    #[test]
    fn idle_lanes_leave_room_for_new_writers() {
        assert!(!can_park(2, 1, 0));
        assert!(!can_park(4, 0, 0));
        assert!(can_park(4, 2, 0));
        assert!(!can_park(4, 1, 1));
        assert!(!can_park(1024, 100, 8));
    }
}
