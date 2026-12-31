//! Shared validation and commit path for API updates and persisted native edits.
use super::*;

pub(super) struct Update<'a> {
    state: &'a Shared,
    pub(super) id: &'a str,
    pub(super) entry: Entry,
    pub(super) key: String,
    pub(super) cluster: u64,
    pub(super) address: String,
    pub(super) cdc_cluster_id: String,
    downstream: String,
    resuming: bool,
}

impl<'a> Update<'a> {
    /// The caller holds the per-feed lifecycle reservation until this returns.
    pub(super) async fn run(
        state: &'a Shared,
        id: &'a str,
        bound: &Value,
        resuming: bool,
    ) -> Result<(), ApiError> {
        {
            let manager = state.lock().await;
            Self::check(&manager, id, resuming)?;
        }
        native_mq::BindingChange::reconcile_reserved(state, id).await?;
        let mut update = {
            let manager = state.lock().await;
            let entry = Self::check(&manager, id, resuming)?.clone();
            Self {
                state,
                id,
                key: manager.key(id),
                cluster: manager.manifest.binding.cluster_id,
                address: manager.address.clone(),
                cdc_cluster_id: manager.manifest.binding.cdc_cluster_id.clone(),
                downstream: entry.downstream(&manager.base.downstream).to_owned(),
                entry,
                resuming,
            }
        };
        let uri = &update
            .entry
            .native
            .as_ref()
            .context("missing native configuration")?
            .sink_uri;
        if crate::kafka::is_kafka(uri) || crate::pulsar::is_pulsar(uri) {
            update.update_native_mq(bound).await?;
        } else if update.entry.storage.is_some() {
            update.update_native_storage(bound).await?;
        } else {
            // Status and selection checks must use the candidate password
            // when the old one has already been revoked. A different target
            // cannot supply progress for this feed. The full validation below
            // still diagnoses same-cluster and unsupported destination changes.
            let native = update.entry.native.as_ref().unwrap();
            if let Some(candidate) = bound["sink_uri"].as_str().filter(|s| !s.is_empty()) {
                if let Ok(dsn) = crate::sql_batch::update_uri(uri, candidate, &native.replica) {
                    update.downstream = dsn;
                }
            }
            update.update_native_config(bound).await?;
        }
        native_mq::BindingChange::reconcile_reserved(state, id).await?;
        Ok(())
    }

    fn check<'m>(manager: &'m Manager, id: &str, resuming: bool) -> Result<&'m Entry, ApiError> {
        exists(manager, id)?;
        if !manager.lifecycle_reserved(id) {
            return Err(anyhow::anyhow!("native update has no lifecycle reservation").into());
        }
        let entry = &manager.manifest.feeds[id];
        if !(matches!(entry.state.as_str(), "stopped" | "failed")
            || resuming && entry.state == "finished")
        {
            return Err(bad(
                "[CDC:ErrChangefeedUpdateRefused]native changefeed must be stopped before updating",
            ));
        }
        if manager.workers.contains_key(id) || entry.draining || entry.resume.is_some() {
            return Err(bad(
                "[CDC:ErrChangefeedUpdateRefused]previous lifecycle operation is still draining",
            ));
        }
        Ok(entry)
    }

    async fn manager(&self) -> Result<tokio::sync::MutexGuard<'_, Manager>, ApiError> {
        let manager = self.state.lock().await;
        let current = Self::check(&manager, self.id, self.resuming)?;
        if current.generation != self.entry.generation || current.state != self.entry.state {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "changefeed changed during configuration update".into(),
            ));
        }
        Ok(manager)
    }

    pub(super) async fn persist(&self, entry: Entry) -> Result<(), ApiError> {
        let mut manager = self.manager().await?;
        if let Some(spec) = entry.mq() {
            // Recheck under the manifest lock so a concurrent create cannot
            // turn a standalone PD cursor into an uncoordinated shared topic.
            if manager.manifest.feeds.iter().any(|(id, peer)| {
                id != self.id
                    && peer.state != "removing"
                    && (peer.pd_sink != entry.pd_sink)
                    && peer.mq().is_some_and(|other| {
                        crate::mq::topic_group::same_topic(&spec, &other, false)
                    })
            }) {
                return Err(bad(
                    "[CDC:ErrRustUnsupportedFeature]cannot mix SQL and PD topic registries",
                ));
            }
        }
        let mut next = manager.manifest.clone();
        next.feeds.insert(self.id.to_owned(), entry);
        manager.persist(next).await?;
        Ok(())
    }

    pub(super) async fn fenced_config(&self) -> Result<Config, ApiError> {
        let mut manager = self.manager().await?;
        manager.restore_placement(self.id).await?;
        drop(manager);
        let (manager, _) = lifecycle::stop(self.state, self.id).await?;
        Self::check(&manager, self.id, self.resuming)?;
        Ok(manager.config(self.id))
    }

    pub(super) async fn check_target_update(&self, target: u64) -> Result<(), ApiError> {
        let mut boundary = self.manager().await?.target_update(self.id, target)?;
        if let TargetBoundary::Sql { config, .. } = &mut boundary {
            config.downstream.clone_from(&self.downstream);
        }
        boundary.check(target).await
    }

    pub(super) async fn verify_native_selection(
        &self,
        replica: &Value,
        uri: &str,
        protocol: &str,
    ) -> std::result::Result<u64, ApiError> {
        let parsed = crate::compat::uri::Uri::parse(uri)
            .map_err(|e| bad(format!("[CDC:ErrSinkURIInvalid]{e}")))?;
        let topic = String::from_utf8_lossy(&parsed.path)
            .trim_matches('/')
            .to_owned();
        if matches!(
            parsed.scheme.as_str(),
            "kafka" | "kafka+ssl" | "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
        ) && topic.is_empty()
        {
            return Err(bad(
                "[CDC:ErrSinkURIInvalid]no topic is specified in sink-uri",
            ));
        }
        let (mut config, source, info, mut target) = {
            let manager = self.manager().await?;
            (
                manager.config(self.id),
                manager.feed_source(self.id)?,
                manager.base_info(self.id),
                manager.info_target(self.id)?,
            )
        };
        if let InfoTarget::Sql { uri, .. } = &mut target {
            uri.clone_from(&self.downstream);
        }
        let start = self
            .entry
            .checkpoint_override
            .or(self.entry.start_ts)
            .context("missing native baseline")?;
        let checkpoint = match &target {
            InfoTarget::Blackhole {
                authority,
                key,
                cluster_id,
                ..
            } => crate::blackhole::read(authority, key, *cluster_id, start)
                .await?
                .map_or(start, |record| record.checkpoint),
            _ => target.read(info).await.map_err(sink_connection_error)?["checkpoint_tso"]
                .as_u64()
                .unwrap_or(start),
        };
        let checkpoint = config.recovery_checkpoint(&self.key, checkpoint).await?;
        let filter = crate::native_create::filter(replica).map_err(bad)?;
        config.force_replicate = true;
        let mut pd = source.bound_pd().await?;
        let snapshot =
            crate::catalog::snapshot(&config, &filter, &mut pd, &self.key, checkpoint).await?;
        let tables = snapshot
            .tables
            .iter()
            .map(|info| crate::table_verifier::Table {
                schema: info["db_name"].as_str().unwrap(),
                info,
                eligible: crate::preflight::eligible(info),
            })
            .collect::<Vec<_>>();
        crate::table_verifier::verify(
            &serde_json::from_value(replica.clone()).map_err(bad)?,
            &parsed.scheme,
            &topic,
            protocol,
            &tables,
        )
        .map_err(|error| bad(format!("[CDC:ErrChangefeedUpdateRefused]{error}")))?;
        if replica["force_replicate"] != true
            && replica["ignore_ineligible_table"] != true
            && tables.iter().any(|table| !table.eligible)
        {
            return Err(bad(
                "[CDC:ErrTableIneligible]table selection includes an ineligible table",
            ));
        }
        Ok(checkpoint)
    }

    /// Stop the old writer and establish an independent archive from the
    /// delivered checkpoint. A redo resolved timestamp may include unflushed SQL.
    async fn rebase_redo(
        &self,
        entry: &mut Entry,
        candidate: Option<crate::redo::managed::Consistent>,
    ) -> Result<(), ApiError> {
        if self.entry.state != "stopped" {
            return Err(bad(
                "[CDC:ErrChangefeedUpdateRefused]pause the feed before changing its redo binding",
            ));
        }
        if self.entry.redo.is_none() {
            self.settle_selection().await?;
        } else {
            let (manager, target) = lifecycle::stop(self.state, self.id).await?;
            let old = manager.redo(self.id)?.context("missing redo binding")?;
            drop(manager);
            target.drain().await?;
            crate::redo::managed::verify_handoff(&old.location, &old.owner, &self.downstream)
                .await
                .map_err(bad)?;
        }
        let native = entry.native.as_ref().context("missing native feed")?;
        let checkpoint = self
            .verify_native_selection(&native.replica, &native.sink_uri, "")
            .await?;
        let generation = crate::redo::managed::unique_id()?;
        entry.redo = candidate;
        entry.generation = Some(generation);
        entry.checkpoint_override = Some(checkpoint);
        if entry.redo.is_none() {
            // An earlier non-redo run may have left a historical catalog.
            // Only discard that dormant state while the redo binding is
            // authoritative. The old archive is never deleted or modified.
            let config = {
                let manager = self.manager().await?;
                maintainer::project(manager.config(self.id), entry)
            };
            let mut down = lifecycle::connect_mutating(&config, &self.key, self.cluster).await?;
            crate::catalog::native::clear_markers(&config, &self.key, &mut down).await?;
            crate::catalog::native::remove(&config, &self.key).await?;
            down.close().await.map_err(anyhow::Error::from)?;
        }
        Ok(())
    }

    async fn update_native_config(&self, bound: &Value) -> Result<(), ApiError> {
        let sink = bound["sink_uri"].as_str().filter(|uri| !uri.is_empty());
        if self.entry.sink_plugin.is_some()
            && (sink.is_some() || bound["replica_config"].is_object())
        {
            return Err(bad(
                "[CDC:ErrRustUnsupportedFeature]changing extension sink configuration requires a new feed",
            ));
        }
        let blackhole = self.entry.blackhole();
        let redo = self.entry.redo.is_some();
        let native = self.entry.native.as_ref().unwrap();
        if blackhole && sink.is_some_and(|uri| !uri.starts_with("blackhole://")) {
            if let Some(uri) = sink.filter(|uri| crate::storage::is_storage(uri)) {
                let parsed = crate::compat::uri::Uri::parse(uri)
                    .map_err(|_| bad("[CDC:ErrSinkURIInvalid]invalid storage URI"))?;
                if matches!(parsed.scheme.as_str(), "s3" | "gs" | "gcs") && parsed.host.is_empty() {
                    return Err(bad("[CDC:ErrSinkURIInvalid]missing storage bucket"));
                }
            }
            if bound["replica_config"].is_object() {
                let mut request = bound.clone();
                request["sink_uri"] = json!(sink.unwrap());
                let prepared =
                    crate::replica_validation::prepare(&request, crate::preflight_storage::check)
                        .await
                        .map_err(|error| bad(format!("[CDC:ErrInvalidReplicaConfig]{error}")))?;
                self.verify_native_selection(&prepared.replica, sink.unwrap(), &prepared.protocol)
                    .await?;
            }
            return Err(bad(
                "[CDC:ErrRustUnsupportedFeature]changing blackhole sink type requires a new feed",
            ));
        }
        let replacement = if bound["replica_config"].is_object() {
            if !blackhole && !crate::sql_sink::is_sql(&native.sink_uri) {
                return Err(bad("[CDC:ErrRustUnsupportedFeature]native configuration replacement currently requires a SQL feed"));
            }
            let mut request = bound.clone();
            request["sink_uri"] = json!(sink.unwrap_or(&native.sink_uri));
            let prepared =
                crate::replica_validation::prepare(&request, crate::preflight_storage::check)
                    .await
                    .map_err(|e| {
                        let msg = mask_description_uri(
                            &e.to_string(),
                            request["replica_config"]["consistent"]["storage"]
                                .as_str()
                                .unwrap_or(""),
                        );
                        let status = if e.stage == "storage" {
                            StatusCode::INTERNAL_SERVER_ERROR
                        } else {
                            StatusCode::BAD_REQUEST
                        };
                        ApiError(status, format!("[CDC:ErrInvalidReplicaConfig]{msg}"))
                    })?;
            crate::native_create::runtime_guard(
                &prepared.replica,
                sink.unwrap_or(&native.sink_uri),
            )
            .await
            .map_err(|e| bad(format!("[CDC:ErrRustUnsupportedFeature]{e}")))?;
            if crate::syncpoint::Spec::from_replica(&prepared.replica)
                .map_err(bad)?
                .is_some()
            {
                let mut down = connect_feed(&self.downstream)
                    .await
                    .map_err(sink_connection_error)?;
                let result = sqlx::query_scalar::<_, String>("SELECT @@tidb_current_ts")
                    .fetch_one(&mut down)
                    .await;
                down.close().await.map_err(anyhow::Error::from)?;
                result.map_err(|e| {
                    bad(format!(
                        "[CDC:ErrInvalidReplicaConfig]syncpoints require a TiDB downstream: {e}"
                    ))
                })?;
            }
            if !blackhole
                && prepared.replica["force_replicate"] != native.replica["force_replicate"]
            {
                return Err(bad("[CDC:ErrRustUnsupportedFeature]replacing force_replicate requires a new baseline"));
            }
            if redo && prepared.replica["consistent"]["level"] == "eventual" {
                validate_redo_collector_update(&native.replica, &prepared.replica)
                    .map_err(|error| bad(format!("[CDC:ErrRustUnsupportedFeature]{error}")))?;
            }
            if !blackhole && !redo {
                if crate::table_route::Spec::from_replica(&prepared.replica).map_err(bad)?
                    != crate::table_route::Spec::from_replica(&native.replica).map_err(bad)?
                    || crate::native_create::filter(&prepared.replica).map_err(bad)?
                        != crate::native_create::filter(&native.replica).map_err(bad)?
                {
                    self.settle_selection().await?;
                }
                self.verify_native_selection(
                    &prepared.replica,
                    sink.unwrap_or(&native.sink_uri),
                    &prepared.protocol,
                )
                .await?;
            }
            Some(prepared.replica)
        } else {
            None
        };
        let replica = replacement.as_ref().unwrap_or(&native.replica);
        validate_transaction_order_update(&native.replica, replica, sink).map_err(bad)?;
        // Removing the opt-in on a config-only update must also recheck
        // the existing SQL destination, before persisting the replacement.
        let sink_to_check = sink.or_else(|| {
            (replacement.is_some() && native.replica["allow_same_cluster"] == true)
                .then_some(native.sink_uri.as_str())
        });
        if let Some(uri) = sink_to_check.filter(|uri| crate::sql_sink::is_sql(uri)) {
            let dsn = crate::sql_batch::project(uri, replica).map_err(bad)?;
            let mut down = crate::sql_sink::connect(&dsn)
                .await
                .map_err(|e| sink_connection_error(e.into()))?;
            let isolated = crate::table_route::Isolation::from_replica(replica)
                .map_err(|e| bad(format!("[CDC:ErrInvalidReplicaConfig]{e}")))?;
            let result = match isolated {
                Some(_) => Ok(()),
                None => crate::resume::check_target(&mut down, self.cluster).await,
            };
            if let Err(error) = result {
                if self.resuming {
                    return Err(resume_error(error));
                }
                if error.is::<crate::resume::SameCluster>() {
                    return Err(bad(format!(
                        "[CDC:ErrSameUpstreamDownstream]{}",
                        crate::resume::SameCluster::during("updating")
                    )));
                }
                return Err(ApiError::from(error));
            }
            down.close().await.map_err(anyhow::Error::from)?;
        }
        let mut moved = false;
        let downstream = if blackhole {
            if replacement.is_some() || sink.is_some() {
                let uri = sink.unwrap_or(&native.sink_uri);
                crate::mq::Spec::parse(uri, vec![]).map_err(bad)?;
                crate::native_create::runtime_guard(replica, uri)
                    .await
                    .map_err(|e| bad(format!("[CDC:ErrRustUnsupportedFeature]{e}")))?;
                self.verify_native_selection(replica, uri, "").await?;
            }
            None
        } else if let Some(uri) = sink {
            crate::native_create::runtime_guard(replica, uri)
                .await
                .map_err(bad)?;
            let dsn = match crate::sql_batch::update_uri(&native.sink_uri, uri, replica) {
                Ok(dsn) => dsn,
                Err(_) if crate::sql_sink::is_sql(uri) => {
                    moved = true;
                    // Native progress is bound to the GID in PD. Fence the old
                    // writer and reject a move across an unfinished DDL.
                    if !redo {
                        self.settle_selection().await?;
                        if replacement.is_none() {
                            self.verify_native_selection(replica, uri, "").await?;
                        }
                    }
                    let dsn = crate::sql_batch::project(uri, replica).map_err(bad)?;
                    crate::sql_sink::check_server_timezone(&dsn).map_err(bad)?;
                    dsn
                }
                Err(error) => return Err(bad(error)),
            };
            Some(dsn)
        } else if replacement.is_some() {
            Some(crate::sql_batch::project(&native.sink_uri, replica).map_err(bad)?)
        } else {
            None
        };
        let target = bound["target_ts"].as_u64().unwrap_or(0);
        if target != 0 {
            self.check_target_update(target).await?;
        }
        if target != 0 || sink.is_some() || replacement.is_some() {
            let mut entry = self.entry.clone();
            if target != 0 {
                entry.target_ts = target;
            }
            if let Some(uri) = sink {
                let native = entry.native.as_mut().unwrap();
                native.sink_uri = uri.into();
            }
            if let Some(downstream) = downstream {
                entry.native.as_mut().unwrap().downstream = Some(downstream);
            }
            if let Some(replica) = replacement {
                entry.sorter.memory_quota_bytes = replica["memory_quota"].as_u64().unwrap();
                entry.sorter.validate().map_err(bad)?;
                entry.integrity =
                    serde_json::from_value(replica["integrity"].clone()).map_err(bad)?;
                entry.filter = Some(crate::native_create::filter(&replica).map_err(bad)?);
                if blackhole {
                    entry.force_replicate = replica["force_replicate"].as_bool().unwrap_or(false);
                }
                entry.native.as_mut().unwrap().replica = replica;
            }
            let selected = entry.native.as_ref().unwrap();
            let candidate =
                crate::native_create::redo(&selected.replica, &selected.sink_uri).map_err(bad)?;
            let rebase = match (&self.entry.redo, &candidate) {
                (None, None) => false,
                (Some(old), Some(next)) => moved || old.storage != next.storage,
                _ => true,
            };
            if rebase {
                self.rebase_redo(&mut entry, candidate).await?;
            } else {
                entry.redo = candidate;
            }
            self.persist(entry).await?;
        }
        Ok(())
    }
}

fn sink_connection_error(error: anyhow::Error) -> ApiError {
    if crate::sql_writer::number(&error) == Some(1045) {
        bad("[CDC:ErrSinkURIInvalid]SQL sink rejected the supplied credentials")
    } else {
        error.into()
    }
}

pub(super) enum TargetBoundary {
    Blackhole {
        authority: Box<crate::presence::Authority>,
        key: String,
        cluster: u64,
        start: u64,
    },
    Redo {
        location: crate::redo::Location,
        owner: String,
    },
    Sql {
        config: Box<Config>,
        key: String,
        cluster: u64,
    },
}

impl TargetBoundary {
    pub(super) async fn check(self, target: u64) -> Result<(), ApiError> {
        // A lower target cannot retract published redo or partially applied DDL.
        let pending = match self {
            Self::Blackhole {
                authority,
                key,
                cluster,
                start,
            } => crate::blackhole::read(&authority, &key, cluster, start)
                .await?
                .map(|record| record.checkpoint),
            Self::Redo { location, owner } => crate::redo::managed::meta(&location, &owner)
                .await?
                .map(|meta| meta.resolved),
            Self::Sql { config, key, .. } if config.native_sql() => {
                crate::catalog::native::pending_ts(&config, &key).await?
            }
            Self::Sql {
                config,
                key,
                cluster,
            } => {
                let mut down = lifecycle::connect_mutating(&config, &key, cluster).await?;
                crate::worker::metadata(&mut down).await?;
                sqlx::query_scalar::<_, u64>("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
                    .bind(key)
                    .fetch_optional(&mut down)
                    .await
                    .map_err(anyhow::Error::from)?
            }
        };
        if pending.is_some_and(|ts| ts > target) {
            return Err(bad("[CDC:ErrRustUnsupportedFeature]target_ts precedes a pending DDL or published redo boundary"));
        }
        Ok(())
    }
}

/// A paused span writer may already have committed part of a transaction
/// beyond the root checkpoint. URI-only updates skip replica normalization.
fn validate_transaction_order_update(
    old: &Value,
    replacement: &Value,
    sink: Option<&str>,
) -> anyhow::Result<()> {
    use crate::replica_validation::{ordered_transactions, ORDERED};
    let ordered = ordered_transactions(old);
    let uri = sink
        .filter(|uri| crate::sql_sink::is_sql(uri))
        .map(crate::compat::uri::Uri::parse)
        .transpose()?;
    let level = uri.as_ref().map(|uri| uri.get("transaction-atomicity"));
    anyhow::ensure!(
        ordered == ordered_transactions(replacement)
            && level
                .is_none_or(|value| value.is_empty() || (value == ORDERED.as_bytes()) == ordered),
        "transaction ordering is controlled by the sorter-txn build feature"
    );
    Ok(())
}

/// Changing a reader limit must keep the persisted archive binding and all
/// other execution settings intact. ReplicaConfig updates replace the whole
/// object, so compare the validated full objects rather than merging a patch.
fn validate_redo_collector_update(old: &Value, replacement: &Value) -> anyhow::Result<()> {
    for replica in [old, replacement] {
        anyhow::ensure!(
            replica["consistent"]["level"] == "eventual",
            "changing redo consistency requires a new baseline"
        );
        crate::source::collector_batch::Spec::from_consistent(replica)?;
    }
    let without_count = |replica: &Value| {
        let mut replica = replica.clone();
        let consistent = replica["consistent"]
            .as_object_mut()
            .expect("validated eventual consistency is an object");
        consistent.remove("event_collector_batch_count");
        for field in [
            "spool_disk_quota",
            "storage",
            "compression",
            "flush_interval",
            "flush_concurrency",
        ] {
            consistent.remove(field);
        }
        replica.as_object_mut().unwrap().remove("performance_mode");
        replica
    };
    anyhow::ensure!(
        without_count(old) == without_count(replacement),
        "update unrelated execution settings separately from redo writer settings"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_transactions_cannot_be_toggled_by_config_or_uri_updates() {
        let ordered = json!({"sink":{"transaction_atomicity":"ordered"}});
        let ordinary = json!({"sink":{}});
        for (before, after, uri) in [
            (
                &ordinary,
                &ordered,
                "mysql://sink?transaction-atomicity=ordered",
            ),
            (
                &ordered,
                &ordinary,
                "tidb://sink?transaction-atomicity=none",
            ),
        ] {
            assert!(validate_transaction_order_update(before, after, None).is_err());
            assert!(validate_transaction_order_update(before, before, Some(uri)).is_err());
            assert!(validate_transaction_order_update(after, after, Some(uri)).is_ok());
            assert!(
                validate_transaction_order_update(before, before, Some("mysql://sink")).is_ok()
            );
        }
    }

    fn replica() -> Value {
        json!({"filter":{"rules":["redo_batch.*"]},"force_replicate":false,
            "event_collector_batch_count":7,"event_collector_batch_bytes":11,
            "consistent":{"level":"eventual","storage":"file:///tmp/redo-update",
                "event_collector_batch_count":0,"max_log_size":64}})
    }

    #[test]
    fn redo_collector_replacement_preserves_binding_and_accepts_zero_removal_and_limits() {
        for before in [json!(0), json!(3), json!(8192), Value::Null] {
            for after in [json!(0), json!(3), json!(8192), Value::Null] {
                let mut old = replica();
                old["consistent"]["event_collector_batch_count"] = before.clone();
                let mut new = old.clone();
                new["consistent"]["event_collector_batch_count"] = after.clone();
                let snapshots = (old.clone(), new.clone());
                assert!(validate_redo_collector_update(&old, &new).is_ok());
                assert_eq!((old.clone(), new.clone()), snapshots);
                new["consistent"]
                    .as_object_mut()
                    .unwrap()
                    .remove("event_collector_batch_count");
                assert!(validate_redo_collector_update(&old, &new).is_ok());
            }
        }
    }

    #[test]
    fn redo_collector_replacement_rejects_invalid_counts_and_other_execution_changes() {
        let old = replica();
        for count in [json!(-1), json!(8193), json!(1.5), json!("3"), json!(true)] {
            let mut new = old.clone();
            new["consistent"]["event_collector_batch_count"] = count;
            assert!(validate_redo_collector_update(&old, &new).is_err());
        }
        for (pointer, value) in [
            ("/consistent/level", json!("none")),
            ("/consistent/max_log_size", json!(128)),
            ("/filter/rules", json!(["other.*"])),
            ("/force_replicate", json!(true)),
            ("/event_collector_batch_count", json!(3)),
            ("/event_collector_batch_bytes", json!(0)),
        ] {
            let mut new = old.clone();
            *new.pointer_mut(pointer).unwrap() = value;
            assert!(
                validate_redo_collector_update(&old, &new).is_err(),
                "{pointer}"
            );
        }
        for key in ["memory_quota", "enable_sync_point", "sink"] {
            let mut new = old.clone();
            new[key] = json!(1);
            assert!(validate_redo_collector_update(&old, &new).is_err(), "{key}");
        }
    }

    #[tokio::test]
    async fn redo_collector_full_api_replacement_survives_update_binding_and_validation() {
        let uri = "mysql://localhost/";
        let old = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica()}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        crate::native_create::assert_layout_admission(&old, uri).await;
        for count in [json!(0), json!(3), json!(8192), Value::Null] {
            let mut replacement = old.clone();
            replacement["consistent"]["event_collector_batch_count"] = count.clone();
            let bound = crate::config_binding::bind_update(
                &serde_json::to_vec(&json!({"replica_config":replacement})).unwrap(),
            )
            .unwrap();
            let mut request = bound;
            request["sink_uri"] = json!(uri);
            let prepared = crate::replica_validation::prepare(&request, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::assert_layout_admission(&prepared.replica, uri).await;
            assert!(validate_redo_collector_update(&old, &prepared.replica).is_ok());
            assert_eq!(
                prepared.replica["consistent"]["event_collector_batch_count"],
                count
            );
        }
        let partial = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"consistent":{
                "level":"eventual","storage":"file:///tmp/redo-update","event_collector_batch_count":3}}}),
            |_| async { Ok(()) },
        ).await.unwrap();
        assert!(validate_redo_collector_update(&old, &partial.replica).is_err());
    }
}
