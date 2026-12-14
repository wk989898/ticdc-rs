//! Count current logical MQ ranges only after observing their live Source subscriptions.
use super::*;
use crate::codec::Table;
use crate::source::layout::{Assignment, Plan, Replica};

#[derive(Clone, PartialEq, Eq)]
struct Selection {
    assigned: BTreeMap<(i64, String), Replica>,
    whole: BTreeMap<i64, BTreeSet<i64>>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Observed {
    Assigned(i64, String),
    Whole(i64),
}

pub(super) struct Snapshot {
    pub count: usize,
    pub tables: BTreeMap<String, Vec<i64>>,
}

fn observe_owner(observed: &mut BTreeMap<Observed, String>, range: Observed, capture: &str) -> Result<()> {
    if observed.get(&range).is_some_and(|owner| owner != capture) {
        return Err(super::inventory::Changed("MQ Source").into());
    }
    observed.insert(range, capture.to_owned());
    Ok(())
}

struct Identity<'a> {
    feed: &'a str,
    coordinator: &'a str,
    epoch: u64,
    receiver: &'a str,
    keyspace: Value,
}

impl Selection {
    fn new(tables: &[Table], plan: &Plan) -> Result<Self> {
        for table in tables.iter().filter(|table| table.present()) {
            if let Some(layout) = plan.layout(table) {
                layout.validate(table)?;
            }
        }
        Ok(Self::from_physical(&tables.iter().filter(|table| table.present()).map(|table| (table.id, table.physical.clone())).collect(), plan))
    }

    fn from_physical(tables: &BTreeMap<i64, Vec<i64>>, plan: &Plan) -> Self {
        let mut result = Self {
            assigned: BTreeMap::new(),
            whole: BTreeMap::new(),
        };
        for (table, physical) in tables {
            if let Some(layout) = plan.tables.get(table).filter(|layout| &layout.physical == physical) {
                for replica in &layout.spans {
                    result
                        .assigned
                        .insert((*table, replica.id.clone()), replica.clone());
                }
            } else {
                result
                    .whole
                    .insert(*table, physical.iter().copied().collect());
            }
        }
        result
    }

    fn len(&self) -> usize {
        self.assigned.len() + self.whole.values().map(BTreeSet::len).sum::<usize>()
    }

    fn observe(
        &self,
        capture: &str,
        snapshot: &Value,
        identity: &Identity<'_>,
        revision: u64,
        observed: &mut BTreeMap<Observed, String>,
    ) -> Result<()> {
        if snapshot["capture_id"] != capture {
            return Err(super::inventory::Changed("MQ Source").into());
        }
        for session in snapshot["items"].as_array().into_iter().flatten() {
            if session["feed"] != identity.feed
                || session["coordinator"] != identity.coordinator
                || session["epoch"].as_u64() != Some(identity.epoch)
                || session["receiver"] != identity.receiver
                || session["keyspace"] != identity.keyspace
                || !session["checkpoint"].as_u64().is_some_and(|ts| ts > 0)
                || session["resolved"].as_u64() < session["checkpoint"].as_u64()
            {
                continue;
            }
            if !session["assignment"].is_null() {
                let assignment: Assignment = serde_json::from_value(session["assignment"].clone())?;
                if assignment.revision != revision || revision == 0 {
                    continue;
                }
                let key = (assignment.table, assignment.replica.clone());
                let Some(expected) = self.assigned.get(&key) else {
                    continue;
                };
                let span: crate::source::Span = serde_json::from_value(session["span"].clone())?;
                if expected.capture == capture && expected.span == span {
                    observe_owner(observed, Observed::Assigned(assignment.table, assignment.replica), capture)?;
                }
            } else if session["span"].is_null() {
                // One whole-table stream can contain several tables or
                // partitions. Count each selected physical range once.
                for table in session["table_ids"].as_array().into_iter().flatten() {
                    let Some(physical) = table.as_i64().and_then(|id| self.whole.get(&id)) else {
                        continue;
                    };
                    for id in physical {
                        if session["starts"][id.to_string()]
                            .as_u64()
                            .is_some_and(|ts| ts > 0)
                        {
                            observe_owner(observed, Observed::Whole(*id), capture)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn complete(&self, observed: &BTreeMap<Observed, String>) -> Result<usize> {
        if observed.len() != self.len() {
            return Err(super::inventory::Changed("MQ Source").into());
        }
        // The caller separately proves that the current maintainer is running.
        // It owns the table trigger and the ordered MQ acknowledgement stream.
        Ok(observed.len() + 1)
    }

    fn snapshot(&self, observed: &BTreeMap<Observed, String>, receiver: &str) -> Result<Snapshot> {
        let count = self.complete(observed)?;
        let mut tables = BTreeMap::<String, Vec<i64>>::new();
        for (range, capture) in observed {
            let table = match range {
                Observed::Assigned(table, replica) => self.assigned[&(*table, replica.clone())].span.table_id,
                Observed::Whole(physical) => *physical,
            };
            tables.entry(capture.clone()).or_default().push(table);
        }
        // Native spanController.GetAllTasks includes the table-trigger span.
        tables.entry(receiver.to_owned()).or_default().push(0);
        Ok(Snapshot { count, tables })
    }
}

pub(super) async fn read(manager: &Manager, id: &str, receiver: &str, with_owners: bool, blackhole: Option<&crate::blackhole::Inventory>) -> Result<Snapshot> {
    let authority = manager
        .base
        .authority
        .as_ref()
        .context("MQ inventory has no coordinator authority")?;
    let feed = manager.key(id);
    let (plan, revision) = Plan::load(authority, &feed).await?;
    let selection = match blackhole {
        Some(inventory) => Selection::from_physical(&inventory.tables, &plan),
        None => Selection::new(&super::spans::catalog(manager, id).await?.tables()?, &plan)?,
    };
    if selection.assigned.is_empty() && !with_owners {
        // Preserve the existing whole-table inventory contract. Logical range
        // plans require the stronger live subscription proof below.
        return Ok(Snapshot { count: selection.len() + 1, tables: BTreeMap::new() });
    }
    let captures = authority.captures().await?;
    let client = authority
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .build()?;
    let identity = Identity {
        feed: &feed,
        coordinator: &authority.capture_id,
        epoch: authority.coordinator_epoch,
        receiver,
        keyspace: serde_json::to_value(&manager.manifest.feeds[id].keyspace)?,
    };
    let mut observed = BTreeMap::new();
    for (capture, address) in &captures {
        let snapshot: Value = client
            .get(authority.tls.uri(address, "/api/rust/source/subscriptions"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        selection.observe(capture, &snapshot, &identity, revision, &mut observed)?;
    }
    let snapshot = selection.snapshot(&observed, receiver)?;
    let (current_plan, current_revision) = Plan::load(authority, &feed).await?;
    let current = match blackhole {
        // The caller re-reads the active maintainer inventory generation.
        Some(inventory) => Selection::from_physical(&inventory.tables, &current_plan),
        None => Selection::new(&super::spans::catalog(manager, id).await?.tables()?, &current_plan)?,
    };
    if revision != current_revision
        || captures != authority.captures().await?
        || selection != current
    {
        return Err(super::inventory::Changed("MQ Source").into());
    }
    authority.check().await?;
    Ok(snapshot)
}

#[cfg(test)]
#[path = "mq_inventory/tests.rs"]
mod tests;
