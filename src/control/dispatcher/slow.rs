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
mod tests {
    use super::*;
    use std::sync::Arc;
    fn row(
        table: i64,
        start: u64,
        commit: u64,
        handle: u64,
        kind: u64,
    ) -> crate::cdcpb::event::Row {
        let mut key = vec![b't'];
        key.extend_from_slice(&((table as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
        crate::cdcpb::event::Row {
            key,
            start_ts: start,
            commit_ts: commit,
            r#type: crate::cdcpb::event::LogType::Committed as i32,
            op_type: if kind == 0 { 2 } else { 1 },
            value: if kind == 0 { vec![] } else { vec![7; 8192] },
            old_value: if kind == 2 { vec![] } else { vec![8; 8192] },
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn slow_events_group_real_sorter_pages_by_physical_table_start_and_commit() {
        let root = std::env::temp_dir().join(format!("slow-events-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "event-groups",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 32 << 20,
            },
            Arc::default(),
        )
        .await
        .unwrap();
        for handle in (1..=72).rev() {
            store
                .received(&row(41, 101, 200, handle, handle % 3))
                .await
                .unwrap();
        }
        for value in [
            row(41, 102, 200, 80, 2),
            row(42, 101, 200, 90, 1),
            row(41, 103, 201, 100, 0),
        ] {
            store.received(&value).await.unwrap();
        }
        let mut seen = Vec::new();
        walk(&mut store, 201, |value| {
            seen.push(value);
            std::future::ready(())
        })
        .await
        .unwrap();
        assert_eq!(
            seen,
            vec![
                Event::Dml {
                    table: 41,
                    start: 101,
                    commit: 200
                },
                Event::Dml {
                    table: 41,
                    start: 102,
                    commit: 200
                },
                Event::Dml {
                    table: 42,
                    start: 101,
                    commit: 200
                },
                Event::Dml {
                    table: 41,
                    start: 103,
                    commit: 201
                }
            ]
        );
        let mut cursor = Vec::new();
        let first = store.batch(200, &cursor, None).await.unwrap();
        assert!(first.len() < 72);
        cursor = first.last().unwrap().key.clone();
        assert!(!store.batch(200, &cursor, None).await.unwrap().is_empty());
        let mut malformed = row(41, 101, 200, 1, 0);
        malformed.key = b"foreign-key".to_vec();
        assert!(Event::row(&malformed).is_err());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
