//! Each sink owns its plans. Never put them on the shared broker transport:
//! another feed can use the same schema with different column selectors.
use crate::{codec::Table, mq_route::PartitionPlan};
use anyhow::Result;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
};

const CAPACITY: usize = 64;

#[derive(Default)]
pub(crate) struct Cache(Mutex<VecDeque<Box<Entry>>>);

struct Entry {
    id: i64,
    fingerprint: String,
    db: String,
    table: String,
    columns: Vec<(u64, String, u64, u64)>,
    keys: Vec<(usize, Option<u64>)>,
    integer: bool,
    plans: Arc<Plans>,
}

impl Entry {
    fn matches(&self, table: &Table) -> bool {
        // Fingerprints include target routing and the DDL timestamp. A clone
        // can also project or reorder visible columns independently of it.
        self.id == table.id
            && self.db == table.db
            && self.table == table.name
            && self.fingerprint == table.fingerprint
            && self.integer == table.integer
            && self.keys == table.keys
            && self.columns.len() == table.columns.len()
            && self
                .columns
                .iter()
                .zip(&table.columns)
                .all(|((id, name, tp, flag), c)| {
                    *id == c.id && *name == c.name && *tp == c.tp && *flag == c.flag
                })
    }
}

impl Cache {
    pub(crate) fn get(&self, table: &Table) -> Arc<Plans> {
        let mut entries = self.0.lock().unwrap();
        if let Some(index) = entries.iter().position(|e| e.matches(table)) {
            let entry = entries.remove(index).unwrap();
            let plans = entry.plans.clone();
            entries.push_front(entry);
            return plans;
        }
        let plans = Arc::new(Plans::default());
        let entry = Entry {
            id: table.id,
            fingerprint: table.fingerprint.clone(),
            db: table.db.clone(),
            table: table.name.clone(),
            integer: table.integer,
            keys: table.keys.clone(),
            columns: table
                .columns
                .iter()
                .map(|c| (c.id, c.name.clone(), c.tp, c.flag))
                .collect(),
            plans: plans.clone(),
        };
        let evicted = if entries.len() == CAPACITY {
            entries.pop_back()
        } else {
            None
        };
        entries.push_front(Box::new(entry));
        drop(entries);
        drop(evicted);
        plans
    }
}

// Initialize only the protocol actually in use, after the cache lock has been
// released. Errors are never cached. A concurrent builder can win publication.
#[derive(Default)]
pub(crate) struct Plans {
    pub routing: OnceLock<PartitionPlan>,
    pub open: OnceLock<crate::open::Projection>,
    pub canal: OnceLock<crate::canal::Columns>,
    pub simple: OnceLock<crate::simple::Projection>,
    pub debezium: OnceLock<crate::debezium::Schemas>,
    pub avro: crate::avro::Plans,
}
pub(crate) fn prepare<T>(cell: &OnceLock<T>, build: impl FnOnce() -> Result<T>) -> Result<&T> {
    if let Some(value) = cell.get() {
        return Ok(value);
    }
    let value = build()?;
    Ok(cell.get_or_init(|| value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn table(version: u64) -> Result<Table> {
        let mut raw = serde_json::from_str::<Value>(include_str!(
            "../../../../tests/fixtures/sql-batch-native.json"
        ))?["tables"]["pk"]
            .take();
        raw["update_timestamp"] = json!(version);
        Table::from_value(&raw, "bench", "items")
    }

    #[test]
    fn concurrent_versions_and_projected_clones_do_not_share_offsets() -> Result<()> {
        let cache = Cache::default();
        let first = table(10)?;
        let second = table(20)?;
        assert_eq!(first.id, second.id);
        let old = cache.get(&first);
        assert_eq!(first.schema_version, 10);
        let new = cache.get(&second);
        assert_eq!(second.schema_version, 20);
        assert!(!Arc::ptr_eq(&new, &old));
        assert!(Arc::ptr_eq(&old, &cache.get(&table(10)?)));
        let mut changed = first.clone();
        changed.columns.swap(1, 2);
        let projected = cache.get(&changed);
        assert!(!Arc::ptr_eq(&old, &projected));
        let router = crate::mq_route::Spec {
            case_sensitive: true,
            rules: vec![crate::mq_route::Rule {
                matcher: vec!["*.*".into()],
                topic: String::new(),
                partition: "columns".into(),
                index: String::new(),
                columns: vec!["u".into()],
            }],
        }
        .compile(false)?;
        let one = router.cached_plan(&first, &old)?;
        let two = router.cached_plan(&changed, &projected)?;
        assert_eq!(
            one.partition(&[json!(1), json!(42), json!(8)], 1)?.key,
            two.partition(&[json!(1), json!(8), json!(42)], 1)?.key
        );
        assert!(std::ptr::eq(one, router.cached_plan(&first, &old)?));
        Ok(())
    }

    #[test]
    fn schemas_follow_sink_selection_and_target_rename() -> Result<()> {
        let sink = Cache::default();
        let other = Cache::default();
        let original = table(10)?;
        let mut renamed = original.clone();
        renamed.set_target(crate::table_route::Name::new("dest", "renamed"))?;
        let cfg = crate::debezium::Config::default();
        let only_id = crate::filter::ColumnFilter::compile(&["id".into()])?;
        let message = |table: &Table, cache: &Cache, selector| -> Result<Value> {
            let plans = cache.get(table);
            let encoder = crate::debezium::RowEncoder::new(table, &cfg, selector, &plans)?;
            let packet = encoder.encode(123, Some(&[json!(1), json!(2), json!(3)]), None, 5)?;
            Ok(serde_json::from_slice(&packet.value)?)
        };
        let all = message(&original, &sink, None)?;
        let selected = message(&original, &other, Some(&only_id))?;
        assert_eq!(
            all["schema"]["fields"][1]["fields"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            selected["schema"]["fields"][1]["fields"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let after = message(&renamed, &sink, None)?;
        assert_ne!(all["schema"]["name"], after["schema"]["name"]);
        assert_eq!(after["payload"]["source"]["table"], "renamed");
        assert_eq!(all, message(&original, &sink, None)?);
        Ok(())
    }

    #[test]
    fn eviction_retains_active_batches_and_does_not_cache_errors() -> Result<()> {
        let cache = Cache::default();
        let first = table(1)?;
        let active = cache.get(&first);
        assert!(prepare(&active.canal, || anyhow::bail!("incomplete schema")).is_err());
        let cfg = crate::canal::Config::default();
        let _ = crate::canal::RowEncoder::new(&first, &cfg, None, &active)?;
        let columns = active.canal.get().unwrap();
        for i in 2..=CAPACITY {
            cache.get(&table(i as u64)?);
        }
        assert!(Arc::ptr_eq(&active, &cache.get(&first)));
        cache.get(&table(1000)?);
        assert_eq!(cache.0.lock().unwrap().len(), CAPACITY);
        assert!(Arc::ptr_eq(&active, &cache.get(&first)));
        for i in 1..=CAPACITY {
            cache.get(&table(1000 + i as u64)?);
        }
        assert!(!Arc::ptr_eq(&active, &cache.get(&first)));
        assert!(std::ptr::eq(columns, active.canal.get().unwrap()));
        Ok(())
    }
}
