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
mod tests {
    use super::*;
    #[test]
    fn source_drop_retires_routed_schema_and_periodic_bootstrap_together() {
        let fixture = crate::mq::routing_tests::fixture();
        let table = crate::mq::routing_tests::table(&fixture);
        let now = Instant::now();
        let cfg = Config::default();
        for removal in 0..3 {
            let mut state = State::at(now);
            state.remember(&table);
            assert!(state
                .receive(&table, "route.SourceDB.items", 3, 1, now)
                .is_some());
            state.sent(table.id, now, 0);
            // Egress names must not become cache keys.
            state.forget_name(table.target_db(), table.target_name());
            assert!(state.named(&table.db, &table.name).is_some());
            assert_eq!(state.poll(&cfg, now + Duration::from_secs(121)).len(), 1);
            match removal {
                0 => state.forget(table.id),
                1 => state.forget_name(&table.db, &table.name),
                _ => state.forget_database(&table.db),
            }
            assert!(state.by_id(table.id).is_none());
            assert!(state.poll(&cfg, now + Duration::from_secs(126)).is_empty());
        }
    }
    #[test]
    fn native_bootstrap_scan_counter_clock_retry_and_inactive_reentry() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/simple-native.json"))
                .unwrap();
        let table =
            Table::from_value(&fixture["cases"][0]["table_info"], "simple", "items").unwrap();
        let now = Instant::now();
        let mut state = State::at(now);
        let cfg = Config {
            bootstrap_interval_secs: 60,
            bootstrap_message_count: 100,
            ..Default::default()
        };
        assert!(state.receive(&table, "t", 3, 1, now).is_some());
        assert!(
            state.receive(&table, "t", 3, 1, now).is_some(),
            "unacknowledged bootstrap must be retried before rows"
        );
        state.sent(table.id, now, 0);
        assert!(state
            .receive(&table, "t", 3, 99, now + Duration::from_secs(1))
            .is_none());
        assert!(state.poll(&cfg, now + Duration::from_secs(4)).is_empty());
        assert!(state.poll(&cfg, now + Duration::from_secs(5)).is_empty());
        state.receive(&table, "t", 3, 1, now + Duration::from_secs(6));
        assert!(state.poll(&cfg, now + Duration::from_secs(9)).is_empty());
        assert_eq!(state.poll(&cfg, now + Duration::from_secs(10)).len(), 1);
        state.sent(table.id, now + Duration::from_secs(10), 0);
        assert!(state.poll(&cfg, now + Duration::from_secs(15)).is_empty());
        assert_eq!(state.poll(&cfg, now + Duration::from_secs(70)).len(), 1);
        state.sent(table.id, now + Duration::from_secs(70), 0);
        assert!(state.poll(&cfg, now + Duration::from_secs(1900)).is_empty());
        assert!(state
            .receive(&table, "t", 3, 1, now + Duration::from_secs(1901))
            .is_some());
    }
}
