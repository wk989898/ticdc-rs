//! Read only complete buffered DDL; never publish speculative catalog state.
use super::*;

pub(crate) async fn creates(
    catalog: &Catalog,
    names: &crate::database_names::Names,
    filter: &Filter,
    jobs: &Table,
    store: &mut crate::sorter::Store,
    after: u64,
    resolved: u64,
) -> Result<Vec<(Table, u64)>> {
    let mut shadow = catalog.clone();
    let mut names = names.clone();
    let mut future = Vec::new();
    let mut physical = 0;
    'stamps: for ts in store.prefix_stamps(after, resolved, &jobs.prefix).await? {
        let mut cursor = Vec::new();
        let mut job = None;
        loop {
            let rows = store.batch(ts, &cursor, Some(&jobs.prefix)).await?;
            if rows.is_empty() {
                break;
            }
            cursor = rows.last().unwrap().key.clone();
            for row in rows {
                let Ok(decoded) = ddl::read_job(&row, jobs) else {
                    break 'stamps;
                };
                if let Some(decoded) = decoded {
                    if job.replace(decoded).is_some() {
                        break 'stamps;
                    }
                }
            }
        }
        let Some(job) = job else { continue };
        let Ok(job) = names.job(job) else { break };
        // Schema CREATE may precede the selected tables. Other DDL is a
        // speculation barrier; the normal path owns validation and errors.
        if !matches!(job["type"].as_u64(), Some(1 | 3 | 60)) {
            break;
        }
        let Ok(changes) = plan(&mut shadow, filter, &job, ts) else {
            break;
        };
        let new_physical = changes
            .iter()
            .map(|c| c.ddl.table.physical.len())
            .sum::<usize>();
        if physical + new_physical > 32 {
            break;
        }
        for change in changes {
            let table = change.ddl.table;
            if !table.present() || catalog.tables.iter().any(|m| m.schema["id"] == table.id) {
                break 'stamps;
            }
            shadow
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .set(&table)?;
            physical += table.physical.len();
            future.push((table, ts));
        }
    }
    Ok(future)
}

#[cfg(test)]
#[path = "lookahead/tests.rs"]
mod tests;
