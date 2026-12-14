//! HandleEventsSlowly belongs to complete dispatcher events, before sink work.
//! Sorter order keeps each physical-table transaction together across pages.
use anyhow::{ensure, Result};
use std::{future::Future, time::Duration};

const POINT: &str = "ticdc-rs/dispatcher/HandleEventsSlowly";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Event {
    Dml { table: i64, start: u64, commit: u64 },
    Ddl(u64),
    Resolved(u64),
}
impl Event {
    fn row(row: &crate::cdcpb::event::Row) -> Result<Self> {
        ensure!(
            row.key.len() >= 11 && row.key[0] == b't' && &row.key[9..11] == b"_r",
            "invalid slow-event record key"
        );
        let table = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
        Ok(Self::Dml {
            table,
            start: row.start_ts,
            commit: row.commit_ts,
        })
    }
}

pub(super) async fn event(role: &str, revision: u64, event: Event) {
    if !crate::failpoints::active(POINT).await {
        return;
    }
    // Native BasicDispatcher ignores the injected return value and samples
    // rand.Intn(5000) milliseconds for every handled event.
    let lag = rand::random_range(0_u64..5000);
    let (kind, table, start, commit) = match event {
        Event::Dml {
            table,
            start,
            commit,
        } => ("dml", table, start, commit),
        Event::Ddl(commit) => ("ddl", 0, 0, commit),
        Event::Resolved(commit) => ("resolved", 0, 0, commit),
    };
    log::warn!("handle events slowly dispatcher={role} revision={revision} event={kind} table={table} start_ts={start} commit_ts={commit} lag_ms={lag}");
    tokio::time::sleep(Duration::from_millis(lag)).await;
    log::debug!("slow dispatcher event finished dispatcher={role} revision={revision} event={kind} commit_ts={commit}");
}

async fn walk<F, Fut>(store: &mut crate::sorter::Store, end: u64, mut emit: F) -> Result<()>
where
    F: FnMut(Event) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut last = None;
    let mut point = store.first(end).await?;
    while let Some(ts) = point {
        let mut after = Vec::new();
        loop {
            let rows = store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            for row in rows {
                let event = Event::row(&row)?;
                if last != Some(event) {
                    emit(event).await;
                    last = Some(event);
                }
            }
        }
        point = store.next_stamp(ts, end).await?;
    }
    Ok(())
}

pub(super) async fn rows(
    store: &mut crate::sorter::Store,
    end: u64,
    role: &str,
    revision: u64,
    terminal: Event,
) -> Result<()> {
    // Unconfigured/default builds add no sorter pass. Looking up this registration
    // must not spend a counted action before the first real event is handled.
    if !crate::failpoints::configured(POINT).await {
        return Ok(());
    }
    walk(store, end, |value| event(role, revision, value)).await?;
    event(role, revision, terminal).await;
    Ok(())
}

#[cfg(test)]
#[path = "slow/tests.rs"]
mod tests;
