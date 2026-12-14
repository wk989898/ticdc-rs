//! Bootstrap scheduling uses the native five-second scan and per-table counters.
use super::*;
use std::time::{Duration, Instant};
#[derive(Clone)]
pub(crate) struct Active {
    pub table: Table,
    pub topic: String,
    pub partitions: i32,
    received: u64,
    last_send: Option<Instant>,
    last_row: Instant,
}
pub(crate) struct State {
    tables: BTreeMap<i64, Active>,
    last_scan: Option<Instant>,
    last_gc: Option<Instant>,
    schemas: BTreeMap<i64, Table>,
}
impl Default for State {
    fn default() -> Self {
        Self::at(Instant::now())
    }
}
impl State {
    fn at(now: Instant) -> Self {
        Self {
            tables: BTreeMap::new(),
            last_scan: Some(now),
            last_gc: Some(now),
            schemas: BTreeMap::new(),
        }
    }

    pub fn remember(&mut self, table: &Table) {
        self.schemas.insert(table.id, table.clone());
    }
    pub fn named(&self, db: &str, name: &str) -> Option<Table> {
        self.schemas
            .values()
            .find(|t| t.db == db && t.name == name)
            .cloned()
    }
    pub fn by_id(&self, id: i64) -> Option<Table> {
        self.schemas.get(&id).cloned()
    }
    pub fn forget(&mut self, id: i64) {
        self.schemas.remove(&id);
        self.tables.remove(&id);
    }
    pub fn forget_name(&mut self, db: &str, name: &str) {
        self.schemas
            .retain(|_, table| table.db != db || table.name != name);
        self.tables
            .retain(|_, active| active.table.db != db || active.table.name != name);
    }
    pub fn forget_database(&mut self, db: &str) {
        self.schemas.retain(|_, table| table.db != db);
        self.tables.retain(|_, active| active.table.db != db);
    }

    pub fn receive(
        &mut self,
        table: &Table,
        topic: &str,
        partitions: i32,
        count: usize,
        now: Instant,
    ) -> Option<Active> {
        let entry = self.tables.entry(table.id).or_insert_with(|| Active {
            table: table.clone(),
            topic: topic.into(),
            partitions,
            received: 0,
            last_send: None,
            last_row: now,
        });
        entry.table = table.clone();
        entry.partitions = partitions;
        entry.received = entry.received.saturating_add(count as u64);
        entry.last_row = now;
        entry.last_send.is_none().then(|| entry.clone())
    }
    pub fn sent(&mut self, id: i64, now: Instant, remaining: u64) {
        if let Some(t) = self.tables.get_mut(&id) {
            t.last_send = Some(now);
            t.received = remaining;
        }
    }
    pub fn poll(&mut self, cfg: &Config, now: Instant) -> Vec<Active> {
        if self
            .last_scan
            .is_some_and(|last| now.duration_since(last) < Duration::from_secs(5))
        {
            return vec![];
        }
        self.last_scan = Some(now);
        if self
            .last_gc
            .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(30))
        {
            self.last_gc = Some(now);
            self.tables
                .retain(|_, t| now.duration_since(t.last_row) <= Duration::from_secs(1800));
        }
        self.tables
            .values()
            .filter(|t| {
                t.last_send.is_none_or(|last| {
                    now.duration_since(last)
                        >= Duration::from_secs(cfg.bootstrap_interval_secs as u64)
                }) || t.received >= cfg.bootstrap_message_count as u64
            })
            .cloned()
            .collect()
    }
}

#[cfg(test)]
#[path = "bootstrap/tests.rs"]
mod tests;
