//! A persisted controller intent bridges native config publication and the SQL
//! registry binding. Reconciliation holds a fenced control session and never
//! changes a binding that belongs to another transition.
use super::{native_config::Update, *};

pub(super) enum BindingChange {
    Storage(Box<crate::storage::ScopeUpdate>),
    Broker(Box<crate::mq::topic_group::ScopeUpdate>),
    Mq(crate::mq::BindingUpdate),
}

impl BindingChange {
    fn pending(entry: &Entry) -> Option<Self> {
        if let Some(update) = &entry.storage_scope_update {
            Some(Self::Storage(Box::new(update.clone())))
        } else if let Some(update) = &entry.broker_scope_update {
            Some(Self::Broker(Box::new(update.clone())))
        } else {
            entry.mq_rebind.clone().map(Self::Mq)
        }
    }

    fn check(&self, manager: &Manager, id: &str) -> Result<()> {
        let entry = &manager.manifest.feeds[id];
        let (name, matches) = match self {
            Self::Storage(update) => (
                "storage scope",
                entry.storage.as_ref() == Some(&update.spec),
            ),
            Self::Broker(update) => ("broker scope", entry.mq().as_ref() == Some(&update.spec)),
            Self::Mq(update) => ("MQ binding", entry.mq().as_ref() == Some(&update.after)),
        };
        ensure!(
            !manager.workers.contains_key(id),
            "{name} update still has a running worker"
        );
        ensure!(
            matches,
            "{name} intent differs from desired execution binding"
        );
        Ok(())
    }

    async fn apply(&self, config: &Config, id: &str, key: &str, cluster: u64) -> Result<()> {
        let mut down = lifecycle::connect_mutating(config, key, cluster).await?;
        crate::worker::metadata(&mut down).await?;
        match self {
            Self::Storage(update) => {
                let authority = config
                    .authority
                    .as_ref()
                    .context("missing native storage update ownership")?;
                crate::storage::Storage::apply_scope_update(update, key, &mut down, authority)
                    .await?;
            }
            Self::Broker(update) => {
                let authority = config
                    .authority
                    .as_ref()
                    .context("missing native broker update ownership")?;
                crate::mq::topic_group::apply_scope_update(update, key, &mut down, authority)
                    .await?;
            }
            Self::Mq(update) => crate::mq::replace_binding(&mut down, key, update).await?,
        }
        down.close().await?;
        if matches!(self, Self::Mq(_)) {
            log::info!("native MQ binding SQL committed changefeed={id}");
            crate::failpoints::value("ticdc-rs/server/MQBindingAfterSQL").await;
        }
        Ok(())
    }

    async fn commit(self, manager: &mut Manager, id: &str) -> Result<()> {
        let mut next = manager.manifest.clone();
        let entry = next
            .feeds
            .get_mut(id)
            .context("missing changefeed binding intent")?;
        match self {
            Self::Storage(_) => entry.storage_scope_update = None,
            Self::Broker(_) => entry.broker_scope_update = None,
            Self::Mq(_) => entry.mq_rebind = None,
        }
        manager.persist(next).await
    }

    /// The caller holds the per-feed lifecycle reservation across SQL and storage I/O.
    pub(super) async fn reconcile_reserved(state: &Shared, id: &str) -> Result<()> {
        loop {
            let mut manager = state.lock().await;
            ensure!(
                manager.lifecycle_reserved(id),
                "binding change has no lifecycle reservation"
            );
            let Some(change) = Self::pending(&manager.manifest.feeds[id]) else {
                return Ok(());
            };
            change.check(&manager, id)?;
            manager.restore_placement(id).await?;
            drop(manager);
            let (manager, _) = lifecycle::stop(state, id).await?;
            let (config, key, cluster) = (
                manager.config(id),
                manager.key(id),
                manager.manifest.binding.cluster_id,
            );
            drop(manager);
            change.apply(&config, id, &key, cluster).await?;
            let mut manager = state.lock().await;
            change.check(&manager, id)?;
            change.commit(&mut manager, id).await?;
        }
    }
}

impl Manager {
    pub(super) async fn reconcile_mq_binding(&mut self, id: &str) -> Result<()> {
        while let Some(change) = BindingChange::pending(&self.manifest.feeds[id]) {
            self.apply_binding_change(id, change).await?;
        }
        Ok(())
    }

    async fn apply_binding_change(&mut self, id: &str, change: BindingChange) -> Result<()> {
        change.check(self, id)?;
        self.restore_placement(id).await?;
        self.guard_placement(id).await?;
        change
            .apply(
                &self.config(id),
                id,
                &self.key(id),
                self.manifest.binding.cluster_id,
            )
            .await?;
        change.commit(self, id).await
    }
}

impl Update<'_> {
    pub(super) async fn update_native_mq(&self, bound: &Value) -> Result<(), ApiError> {
        let id = self.id;
        let old = &self.entry;
        let native = old.native.as_ref().unwrap();
        let sink = bound["sink_uri"].as_str().filter(|s| !s.is_empty());
        let replacement = bound["replica_config"].is_object();
        let target = bound["target_ts"].as_u64().unwrap_or(0);
        if !replacement && sink.is_none() && target == 0 {
            return Ok(());
        }
        let uri = sink.unwrap_or(&native.sink_uri);
        ensure_same_broker_kind(&native.sink_uri, uri).map_err(bad)?;
        let mut request = bound.clone();
        request["sink_uri"] = json!(uri);
        if !replacement {
            request["replica_config"] = native.replica.clone();
        }
        let mut prepared =
            crate::replica_validation::prepare(&request, crate::preflight_storage::check)
                .await
                .map_err(|e| bad(format!("[CDC:ErrInvalidReplicaConfig]{e}")))?;
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .map_err(|error| native_mq_runtime_guard_error(uri, error))?;
        if prepared.replica["force_replicate"] != native.replica["force_replicate"] {
            return Err(bad(
                "[CDC:ErrRustUnsupportedFeature]replacing force_replicate requires a new baseline",
            ));
        }
        let same_routes = crate::table_route::Spec::from_replica(&prepared.replica).map_err(bad)?
            == crate::table_route::Spec::from_replica(&native.replica).map_err(bad)?;
        if !old.pd_sink
            && (!same_routes
                || crate::native_create::filter(&prepared.replica).map_err(bad)?
                    != crate::native_create::filter(&native.replica).map_err(bad)?)
        {
            self.settle_selection().await?;
        }
        self.verify_native_selection(&prepared.replica, uri, &prepared.protocol)
            .await?;
        if crate::kafka::is_kafka(uri) {
            crate::kafka::probe_native_metadata_at(
                uri,
                Some(&prepared.replica),
                false,
                Some((
                    &self.address,
                    &crate::kafka::client_id::Identity::native(id),
                )),
            )
            .await
            .map_err(|error| native_mq_sink_verification_error(uri, error))?;
        }
        let before = old
            .mq()
            .context("native MQ feed has no execution binding")?;
        let mut new_mq = crate::mq::Spec::native(uri, &prepared.replica)
            .map_err(|error| native_mq_sink_verification_error(uri, error))?
            .with_cluster_id(&self.cdc_cluster_id);
        new_mq.preserve_inactive_router_case(&before);
        if let crate::mq::Spec::Kafka(spec) = &new_mq {
            let runtime = spec
                .for_capture(
                    &self.address,
                    Some(&crate::kafka::client_id::Identity::native(id)),
                )
                .map_err(bad)?;
            crate::kafka::probe_native_options(&runtime)
                .await
                .map_err(|error| native_mq_sink_verification_error(uri, error))?;
        }

        let filter = crate::native_create::filter(&prepared.replica).map_err(bad)?;
        let same_filter = old.filter.as_ref() == Some(&filter);
        let same_publication = same_routes
            && same_filter
            && crate::mq::topic_group::preserves_shared_kafka_binding(&before, &new_mq)
                .map_err(bad)?;
        let mut scope_update = None;
        if !old.pd_sink && (before != new_mq || !same_filter || !same_routes) && !same_publication {
            let config = self.fenced_config().await?;
            let mut down = lifecycle::connect_mutating(&config, &self.key, self.cluster).await?;
            crate::worker::metadata(&mut down).await?;
            if before == new_mq && same_routes && !same_filter {
                let authority = config
                    .authority
                    .as_ref()
                    .context("missing native broker update ownership")?;
                let start = old.start_ts.context("missing native broker start-ts")?;
                let previous = crate::storage::ShareScope::new(
                    old.filter
                        .as_ref()
                        .context("missing previous broker selection")?,
                    start,
                )
                .context("invalid previous broker selection")?;
                let selected = crate::storage::ShareScope::new(&filter, start)
                    .context("invalid replacement broker selection")?;
                scope_update = crate::mq::topic_group::plan_scope_update(
                    &before, &self.key, &previous, &selected, &mut down, authority,
                )
                .await?;
            } else if crate::mq::topic_group::has_member(&mut down, &before, &self.key).await? {
                return Err(bad(
                    "[CDC:ErrRustUnsupportedFeature]a shared broker topic cannot replace one member's sink, filter, or table routes",
                ));
            }
            down.close().await.map_err(anyhow::Error::from)?;
        }
        if target != 0 {
            self.check_target_update(target).await?;
        }
        if crate::kafka::is_kafka(uri) {
            crate::kafka::sasl::preserve_file_overrides(uri, &mut prepared.replica)
                .map_err(|error| native_mq_runtime_guard_error(uri, error))?;
        }
        let mut entry = old.clone();
        if target != 0 {
            entry.target_ts = target;
        }
        entry.kafka = match &new_mq {
            crate::mq::Spec::Kafka(s) => Some(s.as_ref().clone()),
            _ => None,
        };
        entry.pulsar = match &new_mq {
            crate::mq::Spec::Pulsar(s) => Some(s.as_ref().clone()),
            _ => None,
        };
        entry.sorter.memory_quota_bytes = prepared.replica["memory_quota"].as_u64().unwrap();
        entry.sorter.validate().map_err(bad)?;
        entry.integrity =
            serde_json::from_value(prepared.replica["integrity"].clone()).map_err(bad)?;
        entry.filter = Some(filter);
        entry.broker_scope_update = scope_update;
        let native = entry.native.as_mut().unwrap();
        native.sink_uri = uri.to_owned();
        native.replica = prepared.replica;
        if !old.pd_sink && before != new_mq {
            entry.mq_rebind = Some(crate::mq::BindingUpdate {
                before,
                after: new_mq,
            });
        }
        let has_scope_update = entry.broker_scope_update.is_some();
        self.persist(entry).await?;
        if has_scope_update {
            crate::failpoints::value("ticdc-rs/server/BrokerScopeAfterIntent").await;
        }
        log::info!("native MQ binding intent persisted changefeed={id}");
        crate::failpoints::value("ticdc-rs/server/MQBindingAfterIntent").await;
        Ok(())
    }
}
fn ensure_same_broker_kind(before: &str, after: &str) -> Result<()> {
    ensure!(
        crate::kafka::is_kafka(before) && crate::kafka::is_kafka(after)
            || crate::pulsar::is_pulsar(before) && crate::pulsar::is_pulsar(after),
        "native MQ updates cannot change sink type"
    );
    Ok(())
}
