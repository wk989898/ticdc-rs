//! A complete source DDL can invalidate an unfinished merge before the sink
//! reaches that DDL. Cancel the real operator without claiming sink progress.
use super::*;

struct Schema {
    checkpoint: u64,
    physical: BTreeMap<i64, Vec<i64>>,
}
impl Schema {
    async fn load(config: &Config, feed: &str) -> Result<Self> {
        let (checkpoint, catalog) = if config.native_sql() {
            let state = crate::catalog::native::read(config, feed)
                .await?
                .context("missing SQL catalog")?;
            (state.ts, state.catalog)
        } else {
            let mut down =
                sqlx::MySqlConnection::connect_with(&config.tls.sql_options(&config.downstream)?)
                    .await?;
            let (checkpoint, bytes): (u64, String) =
                sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(feed)
                    .fetch_one(&mut down)
                    .await?;
            let catalog: Catalog = serde_json::from_str(&bytes)?;
            down.close().await?;
            (checkpoint, catalog)
        };
        let physical = catalog
            .tables()?
            .into_iter()
            .filter(Table::present)
            .map(|table| (table.id, table.physical))
            .collect();
        Ok(Self {
            checkpoint,
            physical,
        })
    }
    fn invalidation(
        &self,
        transition: &Transition,
        descriptor: Option<&crate::dispatcher::schema::Descriptor>,
    ) -> Result<Option<String>> {
        let expected = &transition
            .after
            .as_ref()
            .context("merge has no replacement geometry")?
            .physical;
        if self.physical.get(&transition.table) != Some(expected) {
            return Ok(Some(format!(
                "committed schema replaced merge geometry at {}",
                self.checkpoint
            )));
        }
        let Some(descriptor) =
            descriptor.filter(|descriptor| descriptor.observed_ts > self.checkpoint)
        else {
            return Ok(None);
        };
        let observed = Table::from_value(&descriptor.table, "", "")?;
        ensure!(
            descriptor.table_id == transition.table && observed.id == transition.table,
            "foreign merge schema descriptor"
        );
        if !descriptor.present
            || observed.physical != *expected
            || descriptor
                .discovered_ts
                .is_some_and(|ts| ts > self.checkpoint)
        {
            return Ok(Some(format!(
                "source DDL replaced merge geometry at {}",
                descriptor.observed_ts
            )));
        }
        Ok(None)
    }
}
fn candidates(
    saved: BTreeMap<String, Transition>,
    pending: &Pending,
) -> BTreeMap<String, Transition> {
    let mut result = saved;
    for transition in pending.transitions.values().filter(|t| t.kind == "merge") {
        result.insert(transition.id.clone(), transition.clone());
    }
    result.retain(|_, transition| {
        transition.abort.is_none()
            && pending
                .transitions
                .get(&transition.table)
                .is_none_or(|t| t.abort.is_none())
    });
    result
}
struct Decision {
    transition: Transition,
    reason: String,
    binding: (String, u64),
}
async fn decisions(
    config: &Config,
    parent: &Authority,
    feed: &str,
    candidates: BTreeMap<String, Transition>,
) -> Result<Vec<Decision>> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let schema = Schema::load(config, feed).await?;
    let source: u64 = feed
        .split(':')
        .next()
        .context("invalid merge feed")?
        .parse()?;
    let mut result = Vec::new();
    for transition in candidates.into_values() {
        let key = crate::dispatcher::schema::descriptor_key(feed, transition.table);
        let saved = parent.assignment(&key).await?;
        let descriptor = saved
            .as_ref()
            .map(|(bytes, _)| {
                serde_json::from_slice::<crate::dispatcher::schema::Descriptor>(bytes)
            })
            .transpose()?;
        if let Some(descriptor) = &descriptor {
            ensure!(
                descriptor.feed == feed && descriptor.source == source,
                "foreign merge DDL observation"
            );
        }
        if let Some(reason) = schema.invalidation(&transition, descriptor.as_ref())? {
            result.push(Decision {
                transition,
                reason,
                binding: (key, saved.map_or(0, |(_, revision)| revision)),
            });
            if result.len() == 16 {
                break;
            }
        }
    }
    parent.check().await?;
    Ok(result)
}

pub(crate) async fn cancel(config: &Config, feed: &str) -> Result<()> {
    let Some(parent) = config.authority.as_ref() else {
        return Ok(());
    };
    let (saved, _) = recovery::load(parent, feed).await?;
    let (pending, _) = super::super::load(parent, feed).await?;
    if decisions(config, parent, feed, candidates(saved, &pending))
        .await?
        .is_empty()
    {
        return Ok(());
    }
    let Some((root, target, source)) = super::super::root(parent, feed).await? else {
        return Ok(());
    };
    ensure!(
        root.epoch == parent.epoch,
        "DDL cancellation maintainer changed"
    );
    let admission = root.admit(&crate::source::layout::key(feed)).await?;
    let mut root = admission.authority.clone();
    root.epoch = parent.epoch;
    let (saved, _) = recovery::load(&root, feed).await?;
    let (pending, _) = super::super::load(&root, feed).await?;
    if decisions(config, &root, feed, candidates(saved, &pending))
        .await?
        .is_empty()
    {
        return Ok(());
    }

    // Revoke delivery before inspecting activation. A child which already
    // adopted ordinary Work wins completion; old in-flight activations cannot
    // race this snapshot after every peer has accepted the routing fence.
    let frozen = root
        .assign(&barrier(feed), b"true".to_vec(), &root.capture_id)
        .await?;
    super::super::synchronize(&root, feed, &target, source, frozen.epoch).await?;
    let inventory = inventories(&root).await?;
    recovery::finish(&root, feed, &inventory).await?;
    let (saved, saved_revision) = recovery::load(&root, feed).await?;
    let (mut pending, pending_revision) = super::super::load(&root, feed).await?;
    let decisions = decisions(config, &root, feed, candidates(saved, &pending)).await?;
    if decisions.is_empty() {
        drop(admission);
        return Box::pin(super::super::super::routing::finish_move(
            config, feed, source,
        ))
        .await;
    }
    let (plan, layout_revision) = Plan::load(&root, feed).await?;
    let mut bindings = vec![
        (crate::source::layout::key(feed), layout_revision),
        (super::super::key(feed), pending_revision),
        (recovery::registry_key(feed), saved_revision),
        (barrier(feed), frozen.epoch),
    ];
    let mut cancelled = Vec::new();
    for decision in decisions {
        let mut transition = decision.transition;
        ensure!(
            pending
                .transitions
                .get(&transition.table)
                .is_none_or(|t| t.id == transition.id),
            "another topology operation occupies an invalid merge"
        );
        let current = plan.tables.get(&transition.table).cloned();
        ensure!(
            current == transition.before || current == transition.after,
            "unfinished merge geometry changed during DDL cancellation"
        );
        let restore = transition.before.clone();
        transition.before = current;
        transition.abort = Some(Abort {
            reason: decision.reason.clone(),
            restore,
        });
        cancelled.push((transition.table, transition.id.clone(), decision.reason));
        bindings.push(decision.binding);
        pending.transitions.insert(transition.table, transition);
    }
    pending.parent = root.epoch;
    root.bind_assignments(&bindings)
        .await?
        .assign(
            &super::super::key(feed),
            serde_json::to_vec(&pending)?,
            &root.capture_id,
        )
        .await?;
    for (table, operation, reason) in cancelled {
        log::info!("abort merge operator feed={feed} table={table} operation={operation} reason={reason} parent={}", root.epoch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn descriptor(
        present: bool,
        observed_ts: u64,
        discovered_ts: Option<u64>,
    ) -> crate::dispatcher::schema::Descriptor {
        let job: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/add-column-job.json"
        ))
        .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        crate::dispatcher::schema::Descriptor {
            feed: "feed".into(),
            source: 7,
            table_id: table.id,
            table: serde_json::from_str(&table.fingerprint).unwrap(),
            present,
            observed_ts,
            discovered_ts,
        }
    }
    #[test]
    fn future_physical_ddl_and_recovery_invalidate_the_old_merge_without_replaying_stale_tombstones(
    ) {
        let original = descriptor(true, 80, Some(50));
        let table = Table::from_value(&original.table, "", "").unwrap();
        let mut transition = super::super::tests::transition();
        transition.table = table.id;
        transition.after.as_mut().unwrap().physical = table.physical.clone();
        let schema = Schema {
            checkpoint: 100,
            physical: BTreeMap::from([(table.id, table.physical.clone())]),
        };
        assert!(schema
            .invalidation(&transition, Some(&descriptor(false, 90, Some(50))))
            .unwrap()
            .is_none());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(false, 200, Some(50))))
            .unwrap()
            .is_some());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(true, 300, Some(250))))
            .unwrap()
            .is_some());
        assert!(schema
            .invalidation(&transition, Some(&descriptor(true, 300, Some(50))))
            .unwrap()
            .is_none());
        let caught_up = Schema {
            checkpoint: 350,
            physical: schema.physical,
        };
        assert!(caught_up
            .invalidation(&transition, Some(&descriptor(true, 300, Some(250))))
            .unwrap()
            .is_none());
    }
    #[test]
    fn committed_drop_and_future_partition_geometry_invalidate_but_schema_only_changes_do_not() {
        let mut observed = descriptor(true, 200, None);
        let table = Table::from_value(&observed.table, "", "").unwrap();
        let mut transition = super::super::tests::transition();
        transition.table = table.id;
        transition.after.as_mut().unwrap().physical = table.physical.clone();
        let schema = Schema {
            checkpoint: 100,
            physical: BTreeMap::from([(table.id, table.physical.clone())]),
        };
        assert!(schema
            .invalidation(&transition, Some(&observed))
            .unwrap()
            .is_none());
        observed.table["partition"] = json!({"enable":true,"type":2,"expr":"id","definitions":[{"id":table.id+1,"name":{"O":"p0","L":"p0"}}]});
        assert!(schema
            .invalidation(&transition, Some(&observed))
            .unwrap()
            .is_some());
        assert!(Schema {
            checkpoint: 300,
            physical: BTreeMap::new()
        }
        .invalidation(&transition, None)
        .unwrap()
        .is_some());
    }
}
