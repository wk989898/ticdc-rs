use super::*;
type Scope = Option<crate::source::KeyspaceIdentity>;
#[derive(Default)]
struct Group {
    connection: Option<Pd>,
    aggregate: Option<crate::source::gc_compat::Aggregate>,
}
#[derive(Default)]
pub(super) struct Publisher {
    groups: BTreeMap<Scope, Group>,
    sql_checkpoints: BTreeMap<String, (String, String, u64)>,
}
impl Publisher {
    // A failed query can reuse a confirmed point for protection, but that point
    // may be behind the actual SQL checkpoint and cannot establish data loss.
    fn sql_checkpoint(
        checkpoints: &mut BTreeMap<String, (String, String, u64)>,
        key: &str,
        entry: &Entry,
        downstream: &str,
        current: Option<&BTreeMap<String, u64>>,
    ) -> (Option<u64>, bool) {
        let mut identity = super::progress::identity(entry);
        if let Some(native) = &entry.native {
            use std::fmt::Write;
            write!(
                &mut identity,
                "/{:016x}{:016x}",
                native.gid.high, native.gid.low
            )
            .unwrap();
        }
        if let Some(current) = current {
            if let Some(&point) = current.get(key) {
                checkpoints.insert(key.to_owned(), (identity, downstream.to_owned(), point));
                return (Some(point), true);
            }
            checkpoints.remove(key);
            return (entry.checkpoint_override.or(entry.start_ts), true);
        }
        let point = checkpoints
            .get(key)
            .filter(|(saved, target, _)| saved == &identity && target == downstream)
            .map(|(_, _, point)| *point);
        (point, false)
    }

    pub(super) async fn round(
        &mut self,
        base: &Config,
        state: &GcState,
        changed: bool,
        period: Duration,
    ) -> Vec<(String, anyhow::Error)> {
        let mut failures = Vec::new();
        let manifest = &state.manifest;
        if let Err(error) = manifest.validate_gc_keyspaces() {
            log::warn!("paused GC invalid keyspace binding: {error:#}");
            return failures;
        }
        let keys = manifest
            .feeds
            .values()
            .filter(|entry| entry.needs_gc())
            .map(|entry| entry.runtime_key(manifest.binding.cluster_id, &manifest.controller_id))
            .collect::<BTreeSet<_>>();
        self.sql_checkpoints.retain(|key, _| keys.contains(key));
        // Keep Classic cleanup behavior, add persisted retired scopes, and
        // include every eligible feed even if its checkpoint cannot be read.
        let mut scopes: BTreeMap<Scope, Vec<(&String, &Entry)>> = BTreeMap::new();
        scopes.entry(None).or_default();
        for scope in &manifest.gc_keyspaces {
            scopes.entry(Some(scope.clone())).or_default();
        }
        for (id, entry) in &manifest.feeds {
            if entry.needs_gc() {
                scopes
                    .entry(entry.keyspace.clone())
                    .or_default()
                    .push((id, entry));
            } else if entry.gc_failed() {
                scopes.entry(entry.keyspace.clone()).or_default();
            }
        }
        for scope in self.groups.keys() {
            scopes.entry(scope.clone()).or_default();
        }
        // A downstream can hold checkpoints from several keyspaces. One
        // complete SQL read per downstream serves this round without merging
        // its per-scope minima or completion state.
        let mut sql_progress: BTreeMap<String, Option<BTreeMap<String, u64>>> = BTreeMap::new();
        for (scope, mut paused) in scopes {
            let group = self.groups.entry(scope.clone()).or_default();
            let mut pd = match async {
                let pd = match group.connection.take() {
                    Some(pd) => pd,
                    None => base.connect_pd().await?.with_gc_ttl(base.gc_ttl),
                };
                ensure!(
                    pd.cluster_id == manifest.binding.cluster_id,
                    "source cluster changed"
                );
                // An empty scope only clears existing service points.
                let pd = if paused.is_empty() {
                    pd.source_for_gc_retirement(scope.as_ref()).await?
                } else {
                    Some(pd.source_for_keyspace(scope.as_ref()).await?)
                };
                pd.map(|pd| pd.with_gc_scope(base.authority.as_ref(), state.revision))
                    .transpose()
            }
            .await
            {
                Ok(Some(pd)) => pd.for_runtime(),
                Ok(None) => continue,
                Err(error) => {
                    log::warn!("paused GC scoped PD connection: {error:#}");
                    continue;
                }
            };
            // GC-failed feeds must not keep their private revision-fenced
            // leases alive after leaving the native aggregate. The manager
            // publishes failure only after draining the writer.
            for (id, entry) in &manifest.feeds {
                if entry.keyspace == scope && entry.gc_failed() {
                    let key =
                        entry.runtime_key(manifest.binding.cluster_id, &manifest.controller_id);
                    let result = async {
                        pd.release(&key).await?;
                        pd.release_prefix(&format!("{key}/")).await
                    }
                    .await;
                    if let Err(error) = result {
                        log::warn!("changefeed {id} failed GC lease cleanup: {error:#}");
                    }
                }
            }
            if group.aggregate.is_none() && base.authority.is_some() {
                match crate::source::gc_compat::Aggregate::new(&pd) {
                    Ok(value) => group.aggregate = Some(value),
                    Err(error) => log::warn!("aggregate GC initialization: {error:#}"),
                }
            }
            let count = paused.len();
            let mut minimum = None;
            let mut complete = true;
            let mut checkpoints = Vec::new();
            paused.sort_by_key(|(_, entry)| entry.redo.is_none());
            for (id, entry) in paused {
                let mut point = None;
                let mut verified = true;
                let result = async {
                    let key = entry.runtime_key(manifest.binding.cluster_id, &manifest.controller_id);
                    if let Some(plan) = &entry.resume {
                        pd.protect(&key, plan.ts).await?;
                        point = Some(plan.ts);
                    } else if entry.pd_cursor() {
                        let authority = base.authority.as_ref().context("missing coordinator authority")?;
                        let cp = crate::blackhole::read(authority, &key, manifest.binding.cluster_id, entry.checkpoint_override.or(entry.start_ts).context("missing cursor baseline")?).await?
                            .map(|record| record.checkpoint).or(entry.checkpoint_override).or(entry.start_ts);
                        if let Some(cp) = cp {
                            pd.protect(&key, cp).await?;
                            point = Some(cp);
                        }
                    } else if let Some(spec) = &entry.redo {
                        let generation = entry.generation.as_deref().context("missing redo generation")?;
                        let location = spec.location(&manifest.controller_id, &entry.storage_key(), generation)?;
                        if let Some(meta) =
                            crate::redo::managed::gc_meta(&location, &format!("{key}/redo/{generation}"))
                                .await?
                        {
                            let (feed, ts) = crate::redo::managed::gc(&meta, pd.cluster_id)?;
                            pd.protect_for_changefeed(&feed, ts, &key).await?;
                            point = Some(ts);
                        } else if let Some(ts) = entry.checkpoint_override.or(entry.start_ts) {
                            // A paused cutover has a baseline before the first publication.
                            pd.protect(&key, ts).await?;
                            point = Some(ts);
                        }
                    } else if entry.native.is_some() && entry.mq().is_none() && base.authority.is_some() {
                        let config = super::maintainer::project(base.clone(), entry);
                        let barrier = crate::catalog::native::barrier(&config, &key).await?
                            .unwrap_or(super::progress::seed(entry));
                        let cp = config.recovery_checkpoint(&key, barrier).await?;
                        pd.protect(&key, cp).await?;
                        point = Some(cp);
                    } else {
                        let downstream = entry.downstream(&base.downstream);
                        if !sql_progress.contains_key(downstream) {
                            let progress = tokio::time::timeout(Duration::from_secs(3), async {
                                let mut down = crate::sql_sink::connect(downstream).await?;
                                let prefix = format!("{}:managed:{}:", manifest.binding.cluster_id, manifest.controller_id);
                                let rows = sqlx::query_as::<_, (String, u64)>(
                                    "SELECT CAST(feed AS CHAR),ts FROM tidb_cdc.checkpoints WHERE LEFT(feed,?)=CAST(? AS BINARY)",
                                )
                                .bind(prefix.len() as u64)
                                .bind(prefix)
                                .fetch_all(&mut down)
                                .await;
                                match rows {
                                    Ok(rows) => Ok(rows.into_iter().collect()),
                                    Err(sqlx::Error::Database(error))
                                        if error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                                            .is_some_and(|error| matches!(error.number(), 1049 | 1146)) =>
                                    {
                                        Ok(BTreeMap::new())
                                    }
                                    Err(error) => Err(anyhow::Error::from(error)),
                                }
                            }).await;
                            sql_progress.insert(downstream.to_owned(), match progress {
                                Ok(Ok(progress)) => Some(progress),
                                error => {
                                    log::warn!("paused SQL checkpoints unavailable: {error:?}");
                                    None
                                }
                            });
                        }
                        let current = sql_progress.get(downstream).and_then(Option::as_ref);
                        let (checkpoint, confirmed) =
                            Self::sql_checkpoint(&mut self.sql_checkpoints, &key, entry, downstream, current);
                        verified = confirmed;
                        if let Some(cp) = checkpoint {
                            let cp = if let Some(authority) = base.authority.as_ref() {
                                let progress = super::progress::SqlProgress::new(entry);
                                cp.max(progress.load(authority, &key).await?)
                            } else {
                                cp
                            };
                            pd.protect(&key, cp).await?;
                            point = Some(cp);
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                if let Err(error) = result {
                    log::warn!("changefeed {id} GC renewal: {error:#}");
                    if verified && crate::source::gc_ttl::fast_fail_code(running_error_code(&error))
                    {
                        failures.push((id.clone(), error));
                    }
                }
                if let Some(point) = point {
                    if verified {
                        checkpoints.push((id.clone(), point));
                    }
                    minimum = Some(minimum.map_or(point, |current: u64| current.min(point)));
                }
                complete &= verified && point.is_some();
            }
            if let Some(aggregate) = group.aggregate.as_mut() {
                if changed || aggregate.due(period) {
                    let result = if count == 0 {
                        aggregate.clear(&mut pd).await
                    } else if complete {
                        match minimum {
                            Some(point) => aggregate.publish(&mut pd, point, count).await,
                            None => Err(anyhow::anyhow!("missing aggregate checkpoint")),
                        }
                    } else {
                        Err(anyhow::anyhow!("retain aggregate GC point until every eligible feed has a protected checkpoint"))
                    };
                    if let Err(error) = result {
                        log::warn!("native aggregate GC renewal: {error:#}");
                    }
                }
                match aggregate.check_checkpoints(&mut pd, &checkpoints).await {
                    Ok(stale) => failures.extend(stale),
                    Err(error) => log::warn!("native aggregate GC checkpoint check: {error:#}"),
                }
            }

            group.connection = Some(pd);
        }
        failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_sql_uses_only_confirmed_points_from_the_current_baseline() {
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"feed", "table":"test.items", "snapshot":false, "start_ts":100,
            "batch_size":8, "state":"normal", "error":null
        }))
        .unwrap();
        let mut checkpoints = BTreeMap::new();
        let rows = BTreeMap::from([("feed".to_owned(), 300)]);
        let empty = BTreeMap::new();

        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
            (None, false)
        );
        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", Some(&empty)),
            (Some(100), true)
        );
        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", Some(&rows)),
            (Some(300), true)
        );
        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
            (Some(300), false)
        );
        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "other-sql", None),
            (None, false)
        );
        entry.generation = Some("new-reset".into());
        assert_eq!(
            Publisher::sql_checkpoint(&mut checkpoints, "feed", &entry, "sql", None),
            (None, false)
        );
    }

    #[tokio::test]
    async fn gc_round_does_not_fail_a_feed_when_only_an_obsolete_checkpoint_is_known() {
        let fixture = crate::source::scoped_gc_test::Fixture::new().await;
        let (mut manager, _) = super::super::tests::manager();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unavailable_sql = format!("mysql://root@{}", listener.local_addr().unwrap());
        drop(listener);

        manager.base.pd = fixture.url();
        manager.base.downstream = unavailable_sql.clone();
        manager.manifest.binding.cluster_id = Pd::connect(&fixture.url()).await.unwrap().cluster_id;
        let entry: Entry = serde_json::from_value(json!({
            "id":"feed", "keyspace":{"name":"keyspace1", "id":1}, "table":"test.items",
            "snapshot":false, "start_ts":70, "batch_size":8, "state":"normal",
        }))
        .unwrap();
        let id = entry.storage_key();
        let key = entry.runtime_key(
            manager.manifest.binding.cluster_id,
            &manager.manifest.controller_id,
        );
        let identity = super::super::progress::identity(&entry);
        manager.manifest.feeds.insert(id, entry);
        let state = GcState {
            manifest: manager.manifest.clone(),
            revision: None,
        };
        let mut publisher = Publisher::default();
        for cached in [None, Some(70), Some(100)] {
            if let Some(checkpoint) = cached {
                publisher.sql_checkpoints.insert(
                    key.clone(),
                    (identity.clone(), unavailable_sql.clone(), checkpoint),
                );
            }
            let failures = publisher
                .round(&manager.base, &state, true, Duration::from_secs(10))
                .await;
            assert!(failures.is_empty(), "{failures:?}");
        }
        assert!(fixture
            .protected_points()
            .iter()
            .any(|(scope, service, point)| {
                *scope == Some(1) && service.ends_with(&key) && *point == 99
            }));
        fs::remove_dir_all(&manager.directory).unwrap();
    }
}
