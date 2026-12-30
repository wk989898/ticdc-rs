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

fn observe_owner(
    observed: &mut BTreeMap<Observed, String>,
    range: Observed,
    capture: &str,
) -> Result<()> {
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
        Ok(Self::from_physical(
            &tables
                .iter()
                .filter(|table| table.present())
                .map(|table| (table.id, table.physical.clone()))
                .collect(),
            plan,
        ))
    }

    fn from_physical(tables: &BTreeMap<i64, Vec<i64>>, plan: &Plan) -> Self {
        let mut result = Self {
            assigned: BTreeMap::new(),
            whole: BTreeMap::new(),
        };
        for (table, physical) in tables {
            if let Some(layout) = plan
                .tables
                .get(table)
                .filter(|layout| &layout.physical == physical)
            {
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
                || session["checkpoint"].as_u64().is_none_or(|ts| ts == 0)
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
                    observe_owner(
                        observed,
                        Observed::Assigned(assignment.table, assignment.replica),
                        capture,
                    )?;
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
                Observed::Assigned(table, replica) => {
                    self.assigned[&(*table, replica.clone())].span.table_id
                }
                Observed::Whole(physical) => *physical,
            };
            tables.entry(capture.clone()).or_default().push(table);
        }
        // Native spanController.GetAllTasks includes the table-trigger span.
        tables.entry(receiver.to_owned()).or_default().push(0);
        Ok(Snapshot { count, tables })
    }
}

pub(super) async fn read(
    source: &super::inventory::Target,
    receiver: &str,
    with_owners: bool,
    blackhole: Option<&crate::blackhole::Inventory>,
) -> Result<Snapshot> {
    let authority = source
        .authority
        .as_ref()
        .context("MQ inventory has no coordinator authority")?;
    let feed = source.feed.clone();
    let (plan, revision) = Plan::load(authority, &feed).await?;
    let selection = match blackhole {
        Some(inventory) => Selection::from_physical(&inventory.tables, &plan),
        None => Selection::new(
            &super::spans::target_catalog(source).await?.tables()?,
            &plan,
        )?,
    };
    if selection.assigned.is_empty() && !with_owners {
        // Preserve the existing whole-table inventory contract. Logical range
        // plans require the stronger live subscription proof below.
        return Ok(Snapshot {
            count: selection.len() + 1,
            tables: BTreeMap::new(),
        });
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
        keyspace: serde_json::to_value(&source.config.keyspace)?,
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
        None => Selection::new(
            &super::spans::target_catalog(source).await?.tables()?,
            &current_plan,
        )?,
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
mod tests {
    use super::*;

    fn fixture() -> (Value, Selection, u64) {
        let recording: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mq-source-inventory-native.json"
        ))
        .unwrap();
        let plan: Plan = serde_json::from_value(recording["plan"]["plan"].clone()).unwrap();
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        job["binlog"]["TableInfo"]["id"] = json!(114);
        let table =
            Table::from_value(&job["binlog"]["TableInfo"], "split_region", "test1").unwrap();
        let selection = Selection::new(&[table], &plan).unwrap();
        assert_eq!(selection.len(), 25);
        let revision = recording["plan"]["revision"].as_u64().unwrap();
        (recording, selection, revision)
    }

    fn view(recording: &Value, selection: &Selection, revision: u64) -> Result<Snapshot> {
        let maintainer = &recording["8300/api/rust/maintainers"];
        let identity = Identity {
            feed: maintainer["items"][0]["feed"].as_str().unwrap(),
            coordinator: maintainer["capture_id"].as_str().unwrap(),
            epoch: maintainer["items"][0]["coordinator_epoch"]
                .as_u64()
                .unwrap(),
            receiver: maintainer["capture_id"].as_str().unwrap(),
            keyspace: Value::Null,
        };
        let mut observed = BTreeMap::new();
        for port in [8300, 8301] {
            let key = format!("{port}/api/rust/source/subscriptions");
            let response = &recording[&key];
            let expected = recording[format!("{port}/api/rust/maintainers")]["capture_id"]
                .as_str()
                .unwrap();
            selection.observe(expected, response, &identity, revision, &mut observed)?;
        }
        selection.snapshot(&observed, identity.receiver)
    }

    fn read(recording: &Value, selection: &Selection, revision: u64) -> Result<usize> {
        Ok(view(recording, selection, revision)?.count)
    }

    #[test]
    fn native_mq_inventory_counts_live_split_subscriptions_without_duplicate_inflation() {
        let (mut recording, selection, revision) = fixture();
        assert_eq!(read(&recording, &selection, revision).unwrap(), 26);
        let items = recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap();
        let mut duplicate = items[0].clone();
        duplicate["id"] = json!("retry-session");
        items.push(duplicate);
        let mut foreign = items[0].clone();
        foreign["feed"] = json!("foreign-feed");
        items.push(foreign);
        assert_eq!(read(&recording, &selection, revision).unwrap(), 26);
    }

    #[test]
    fn native_mq_inventory_rejects_stale_identity_revision_and_wrong_source_scope() {
        let (recording, selection, revision) = fixture();
        for field in [
            "epoch",
            "coordinator",
            "receiver",
            "keyspace",
            "revision",
            "replica",
            "span",
        ] {
            let mut changed = recording.clone();
            let session = &mut changed["8300/api/rust/source/subscriptions"]["items"][0];
            match field {
                "epoch" => session["epoch"] = json!(1),
                "coordinator" | "receiver" => session[field] = json!("replaced-capture"),
                "keyspace" => session[field] = json!({"name":"other","id":1}),
                "revision" => session["assignment"]["revision"] = json!(revision - 1),
                "replica" => session["assignment"]["replica"] = json!("retired-range"),
                "span" => session["span"]["end"] = json!([255]),
                _ => unreachable!(),
            }
            assert!(read(&changed, &selection, revision).is_err(), "{field}");
        }
        let mut changed = recording;
        changed["8301/api/rust/source/subscriptions"]["capture_id"] = json!("new-process");
        assert!(read(&changed, &selection, revision).is_err());
    }

    #[test]
    fn native_mq_inventory_requires_every_range_and_does_not_count_a_plan_alone() {
        let (mut recording, selection, revision) = fixture();
        recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(read(&recording, &selection, revision).is_err());
        recording["8300/api/rust/source/subscriptions"]["items"] = json!([]);
        recording["8301/api/rust/source/subscriptions"]["items"] = json!([]);
        assert!(read(&recording, &selection, revision).is_err());
    }

    #[test]
    fn native_mq_inventory_keeps_whole_partition_ranges_distinct_from_split_ranges() {
        let (mut recording, mut selection, revision) = fixture();
        selection.whole.insert(200, BTreeSet::from([201, 202]));
        let mut session = recording["8300/api/rust/source/subscriptions"]["items"][0].clone();
        session["assignment"] = Value::Null;
        session["span"] = Value::Null;
        session["table_ids"] = json!([200]);
        session["starts"] = json!({"201":10,"202":10});
        let items = recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap();
        items.push(session.clone());
        items.push(session);
        assert_eq!(read(&recording, &selection, revision).unwrap(), 28);
        let listed = view(&recording, &selection, revision).unwrap();
        let physical = listed
            .tables
            .values()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        assert!(physical.contains(&201) && physical.contains(&202));
        assert!(
            !physical.contains(&200),
            "a logical partitioned table is not a physical dispatcher"
        );
        assert_eq!(physical.iter().filter(|&&id| id == 0).count(), 1);
        for session in recording["8300/api/rust/source/subscriptions"]["items"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .filter(|session| session["table_ids"] == json!([200]))
        {
            session["starts"] = json!({"201":10});
        }
        assert!(read(&recording, &selection, revision).is_err());
    }

    mod owner_tests {
        use super::*;

        fn drained() -> Value {
            serde_json::from_str(include_str!(
                "../../../tests/fixtures/native-mq-table-inventory-drain.json"
            ))
            .unwrap()
        }

        fn live_view(recording: &Value) -> Result<Snapshot> {
            let physical = recording["tables"]["items"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|item| item["table_ids"].as_array().unwrap())
                .map(|id| id.as_i64().unwrap());
            let selection = Selection {
                assigned: BTreeMap::new(),
                whole: physical.map(|id| (id, BTreeSet::from([id]))).collect(),
            };
            // Request identity is independent of the possibly absent observations.
            let original = drained();
            let session = original["sources"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|snapshot| snapshot["items"].as_array().unwrap())
                .find(|session| {
                    session["feed"]
                        .as_str()
                        .is_some_and(|feed| feed.ends_with(":mq-drain"))
                })
                .unwrap();
            let identity = Identity {
                feed: session["feed"].as_str().unwrap(),
                coordinator: session["coordinator"].as_str().unwrap(),
                epoch: session["epoch"].as_u64().unwrap(),
                receiver: session["receiver"].as_str().unwrap(),
                keyspace: Value::Null,
            };
            let mut observed = BTreeMap::new();
            for snapshot in recording["sources"].as_array().unwrap() {
                selection.observe(
                    snapshot["capture_id"].as_str().unwrap(),
                    snapshot,
                    &identity,
                    0,
                    &mut observed,
                )?;
            }
            selection.snapshot(&observed, identity.receiver)
        }

        #[test]
        fn native_post_drain_table_list_uses_live_owners_and_includes_table_trigger() {
            let recording = drained();
            let snapshot = live_view(&recording).unwrap();
            let target = recording["target"]["id"].as_str().unwrap();
            assert!(recording["tables"]["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["node_id"] == target));
            assert!(!snapshot.tables.contains_key(target));
            assert_eq!(
                snapshot.count,
                recording["count"]["count"].as_u64().unwrap() as usize
            );
            let mut physical = snapshot
                .tables
                .values()
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            physical.sort();
            assert_eq!(physical, vec![0, 112, 114]);
            let receiver = recording["sources"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|s| s["items"].as_array().unwrap())
                .find(|s| s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")))
                .unwrap()["receiver"]
                .as_str()
                .unwrap();
            assert!(snapshot.tables[receiver].contains(&0));
        }

        #[test]
        fn repeated_sessions_on_one_capture_do_not_inflate_table_inventory() {
            let mut recording = drained();
            for snapshot in recording["sources"].as_array_mut().unwrap() {
                let copies = snapshot["items"].as_array().unwrap().clone();
                snapshot["items"].as_array_mut().unwrap().extend(copies);
            }
            let snapshot = live_view(&recording).unwrap();
            assert_eq!(snapshot.count, 3);
            assert_eq!(snapshot.tables.values().map(Vec::len).sum::<usize>(), 3);
        }

        #[test]
        fn conflicting_live_whole_owners_are_a_read_race_not_an_arbitrary_owner() {
            let mut recording = drained();
            let session = recording["sources"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|s| s["items"].as_array().unwrap())
                .find(|s| s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")))
                .unwrap()
                .clone();
            let target = recording["target"]["id"].clone();
            let drained_capture = recording["sources"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|s| s["capture_id"] == target)
                .unwrap();
            drained_capture["items"]
                .as_array_mut()
                .unwrap()
                .push(session);
            let error = live_view(&recording).err().unwrap();
            assert!(error.is::<crate::server::inventory::Changed>());
        }

        #[test]
        fn missing_live_ranges_do_not_fabricate_hash_owners() {
            let mut recording = drained();
            for snapshot in recording["sources"].as_array_mut().unwrap() {
                snapshot["items"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|s| !s["feed"].as_str().is_some_and(|f| f.ends_with(":mq-drain")));
            }
            assert!(live_view(&recording).is_err());
        }

        #[test]
        fn split_ranges_keep_per_dispatcher_physical_entries_and_one_trigger() {
            let (recording, selection, revision) = fixture();
            let snapshot = view(&recording, &selection, revision).unwrap();
            let entries = snapshot
                .tables
                .values()
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            assert_eq!(snapshot.count, 26);
            assert_eq!(entries.iter().filter(|&&id| id == 114).count(), 25);
            assert_eq!(entries.iter().filter(|&&id| id == 0).count(), 1);
        }
    }
}
