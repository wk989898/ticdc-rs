//! Native file selection changes retain a recoverable file/SQL membership intent.
use super::{native_config::Update, *};

impl Update<'_> {
    pub(super) async fn update_native_storage(&self, bound: &Value) -> Result<(), ApiError> {
        let old = &self.entry;
        let native = old.native.as_ref().unwrap();
        let replacement = bound["replica_config"].is_object();
        let sink = bound["sink_uri"].as_str().filter(|uri| !uri.is_empty());
        let target = bound["target_ts"].as_u64().unwrap_or(0);
        if !replacement && sink.is_none() && target == 0 {
            return Ok(());
        }
        if target != 0 {
            self.check_target_update(target).await?;
        }
        if !replacement && sink.is_none() {
            let mut entry = old.clone();
            entry.target_ts = target;
            self.persist(entry).await?;
            return Ok(());
        }
        let uri = sink.unwrap_or(&native.sink_uri);
        let mut request = bound.clone();
        request["sink_uri"] = json!(uri);
        if !replacement {
            request["replica_config"] = native.replica.clone();
        }
        let prepared =
            crate::replica_validation::prepare(&request, crate::preflight_storage::check)
                .await
                .map_err(|error| bad(format!("[CDC:ErrInvalidReplicaConfig]{error}")))?;
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .map_err(|error| bad(format!("[CDC:ErrRustUnsupportedFeature]{error}")))?;
        let spec = crate::storage::Spec::native(uri, &prepared.replica).map_err(bad)?;
        if old.storage.as_ref() != Some(&spec)
            || prepared.replica["force_replicate"] != native.replica["force_replicate"]
            || crate::table_route::Spec::from_replica(&prepared.replica).map_err(bad)?
                != crate::table_route::Spec::from_replica(&native.replica).map_err(bad)?
        {
            return Err(bad("[CDC:ErrRustUnsupportedFeature]replacing storage dataset, encoding, force_replicate or table routes requires a new baseline"));
        }
        let filter = crate::native_create::filter(&prepared.replica).map_err(bad)?;
        let changed = old.filter.as_ref() != Some(&filter);
        if changed && !old.pd_sink {
            self.settle_selection().await?;
        }
        self.verify_native_selection(&prepared.replica, uri, &prepared.protocol)
            .await?;
        let scope_update = if changed && !old.pd_sink {
            let config = self.fenced_config().await?;
            let authority = config
                .authority
                .as_ref()
                .context("missing native storage update ownership")?;
            let start = old.start_ts.context("missing native storage start-ts")?;
            let before = crate::storage::ShareScope::new(
                old.filter.as_ref().context("missing storage filter")?,
                start,
            )
            .context("invalid previous storage selection")?;
            let after = crate::storage::ShareScope::new(&filter, start)
                .context("invalid replacement storage selection")?;
            let mut down = lifecycle::connect_mutating(&config, &self.key, self.cluster).await?;
            crate::worker::metadata(&mut down).await?;
            let update = crate::storage::Storage::plan_scope_update(
                &spec, &self.key, &before, &after, &mut down, authority,
            )
            .await?;
            down.close().await.map_err(anyhow::Error::from)?;
            update
        } else {
            None
        };
        let mut entry = old.clone();
        if target != 0 {
            entry.target_ts = target;
        }
        entry.storage_scope_update = scope_update;
        entry.storage = Some(spec);
        entry.filter = Some(filter);
        entry.sorter.memory_quota_bytes = prepared.replica["memory_quota"].as_u64().unwrap();
        entry.sorter.validate().map_err(bad)?;
        entry.integrity =
            serde_json::from_value(prepared.replica["integrity"].clone()).map_err(bad)?;
        let native = entry.native.as_mut().unwrap();
        native.sink_uri = uri.to_owned();
        native.replica = prepared.replica;
        self.persist(entry).await?;
        crate::failpoints::value("ticdc-rs/server/StorageScopeAfterIntent").await;
        Ok(())
    }
}
