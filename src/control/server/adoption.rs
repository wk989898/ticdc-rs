//! Startup import of native SQL feeds under the owner and manifest CAS.
use super::*;
use crate::presence::Record;
use crate::source::KeyspaceIdentity;

fn source_record(info: &Value, source: u64) -> bool {
    source != 0
        && info.is_object()
        && info["upstream-id"].as_u64() == Some(source)
        && !info["creator-version"]
            .as_str()
            .is_some_and(crate::native_create::is_project_version)
}

fn selected(info: &Value, source: u64) -> bool {
    source_record(info, source)
        && info["namespace"].as_str().unwrap_or("default") == "default"
        && info["id"].is_null()
}

fn info_path<'a>(key: &'a [u8], prefix: &[u8]) -> Option<(&'a str, &'a str)> {
    let tail = std::str::from_utf8(key.strip_prefix(prefix)?).ok()?;
    let (scope, id) = tail.split_once("/changefeed/info/")?;
    (!scope.is_empty()
        && !scope.contains('/')
        && !matches!(scope, "." | ".." | "__cdc_meta__")
        && crate::native_create::valid_id(id))
    .then_some((scope, id))
}

fn scoped_identity(info: &Value, space: &str, name: &str) -> Result<KeyspaceIdentity> {
    let id = u32::try_from(unsigned(info, "keyspace-id")?)?;
    let scope = KeyspaceIdentity {
        name: space.to_owned(),
        id,
    };
    scope.validate()?;
    ensure!(
        id != 0,
        "NextGen adoption requires a nonzero native keyspace ID"
    );
    if !info["id"].is_null() {
        let display = &info["id"]["display"];
        let embedded_space = display["keyspace"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| display["namespace"].as_str());
        ensure!(
            display["name"].as_str() == Some(name) && embedded_space == Some(space),
            "native record identity differs from its etcd path"
        );
        let gid = &info["id"]["id"];
        ensure!(
            unsigned(gid, "low")? != 0 || unsigned(gid, "high")? != 0,
            "native record has a zero GID"
        );
    }
    Ok(scope)
}

fn scoped_status(info: &Value, status: &Value) -> Result<()> {
    let config = &info["config"];
    ensure!(
        ["enable-active-active", "allow-same-cluster"]
            .iter()
            .all(|field| config[field].is_null() || config[field] == false),
        "native changefeed requires unsupported replication semantics"
    );
    ensure!(
        info["bootstrap-pending"].is_null() || info["bootstrap-pending"] == false,
        "native changefeed has pending bootstrap"
    );
    ensure!(
        matches!(unsigned(status, "progress")?, 0 | 1),
        "native changefeed has an unfinished stop or removal"
    );
    // The SQL recovery path imports native DDL markers. Refuse a checkpoint
    // where Go has explicitly recorded an unfinished table barrier.
    let barrier = unsigned(status, "min-table-barrier-ts")?;
    ensure!(
        barrier == 0 || barrier < unsigned(status, "checkpoint-ts")?,
        "native changefeed has a pending DDL barrier at its checkpoint"
    );
    Ok(())
}

fn unsigned(info: &Value, field: &str) -> Result<u64> {
    if info[field].is_null() {
        Ok(0)
    } else {
        info[field]
            .as_u64()
            .with_context(|| format!("invalid native {field}"))
    }
}

fn baseline(
    info: &Value,
    status: &Value,
    loaded: &native_metadata::legacy::Loaded,
    now: u64,
) -> Result<()> {
    ensure!(
        status.is_object()
            && loaded.start_ts > 0
            && loaded.checkpoint_ts >= loaded.start_ts
            && loaded.checkpoint_ts <= now,
        "legacy status has no valid saved checkpoint"
    );
    let target = unsigned(info, "target-ts")?;
    ensure!(
        target == 0 || target > loaded.start_ts,
        "legacy target_ts does not exceed start_ts"
    );
    ensure!(matches!(info["state"].as_str(), Some("normal" | "stopped"))
        && info["error"].is_null() && info["warning"].is_null(),
        "[CDC:ErrRustUnsupportedFeature]legacy adoption requires a normal or stopped SQL feed without errors");
    Ok(())
}

fn decode_info(record: &Record) -> Option<Value> {
    match serde_json::from_slice(record.value.as_deref()?) {
        Ok(value) => Some(value),
        Err(error) => {
            log::warn!(
                "preserving undecodable native metadata {}: {error}",
                String::from_utf8_lossy(&record.key)
            );
            None
        }
    }
}

struct NativeRecord {
    info: Value,
    record: Record,
    name: String,
    keyspace: Option<KeyspaceIdentity>,
}

impl Manager {
    pub(super) async fn adopt_native(&mut self) -> Result<()> {
        if self.shared.is_none() {
            return Ok(());
        }
        let source = self.manifest.binding.cluster_id;
        let cluster = self.manifest.binding.cdc_cluster_id.clone();
        if self.manifest.binding.kernel.classic() {
            let prefix = format!("/tidb/cdc/{cluster}/default/changefeed/info/");
            loop {
                let records = self
                    .shared
                    .as_ref()
                    .unwrap()
                    .read_prefix(prefix.as_bytes().to_vec(), false)
                    .await?;
                let mut candidate = None;
                for record in records {
                    let name = std::str::from_utf8(&record.key)?
                        .strip_prefix(&prefix)
                        .context("invalid legacy info key")?
                        .to_owned();
                    if self.manifest.feeds.contains_key(&name) {
                        continue;
                    }
                    let Some(info) = decode_info(&record) else {
                        continue;
                    };
                    if selected(&info, source) {
                        ensure!(
                            crate::native_create::valid_id(&name),
                            "invalid legacy feed lookup key"
                        );
                        candidate = Some(NativeRecord {
                            info,
                            record,
                            name,
                            keyspace: None,
                        });
                        break;
                    }
                }
                let Some(candidate) = candidate else {
                    break;
                };
                self.adopt_record(candidate).await?;
            }
            return Ok(());
        }

        let prefix = format!("/tidb/cdc/{cluster}/").into_bytes();
        let mut cursor = None;
        loop {
            let (keys, more) = self
                .shared
                .as_ref()
                .unwrap()
                .native_key_page(&prefix, cursor.as_deref())
                .await?;
            let last = keys.last().cloned();
            for key in keys {
                let Some((space, name)) = info_path(&key, &prefix) else {
                    continue;
                };
                if self
                    .manifest
                    .feeds
                    .values()
                    .any(|entry| entry.keyspace_name() == space && entry.id == name)
                {
                    continue;
                }
                let (space, name) = (space.to_owned(), name.to_owned());
                let record = self.shared.as_ref().unwrap().read_record(key).await?;
                let Some(info) = decode_info(&record) else {
                    continue;
                };
                if !source_record(&info, source) {
                    continue;
                }
                let keyspace = match scoped_identity(&info, &space, &name) {
                    Ok(scope) => scope,
                    Err(error) => {
                        log::warn!("preserving native changefeed {space}/{name}: {error}");
                        continue;
                    }
                };
                self.adopt_record(NativeRecord {
                    info,
                    record,
                    name,
                    keyspace: Some(keyspace),
                })
                .await?;
            }
            if !more {
                break;
            }
            cursor = last;
        }
        Ok(())
    }

    async fn adopt_record(&mut self, candidate: NativeRecord) -> Result<()> {
        let NativeRecord {
            mut info,
            record,
            name,
            keyspace,
        } = candidate;
        let source = self.manifest.binding.cluster_id;
        let cluster = &self.manifest.binding.cdc_cluster_id;
        let space = keyspace
            .as_ref()
            .map_or("default", |scope| scope.name.as_str());
        let id = scoped_identity::storage_key(&name, keyspace.as_ref());
        let shared = self
            .shared
            .as_ref()
            .context("missing native adoption authority")?;
        let status_record = shared
            .read_record(
                format!("/tidb/cdc/{cluster}/{space}/changefeed/status/{name}").into_bytes(),
            )
            .await?;
        let status: Value = serde_json::from_slice(
            status_record
                .value
                .as_deref()
                .context("legacy status checkpoint is missing")?,
        )?;
        if keyspace.is_some() {
            scoped_status(&info, &status)?;
            if info["id"].is_null() {
                info["id"] = json!({"display":{"name":name,"keyspace":space},"id":crate::native_create::Gid::new()});
            }
        }
        let loaded =
            native_metadata::legacy::load(&info, &status, &name, crate::native_create::Gid::new())?;
        ensure!(
            loaded.name == name && loaded.lookup_identity_used == keyspace.is_none(),
            "native lookup identity changed"
        );
        let captures = shared
            .read_prefix(
                format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/").into_bytes(),
                true,
            )
            .await?;
        for capture in captures {
            let value: Value = serde_json::from_slice(
                capture.value.as_deref().context("missing native capture")?,
            )?;
            ensure!(
                value["version"]
                    .as_str()
                    .is_some_and(crate::native_create::is_project_version),
                "[CDC:ErrRustUnsupportedFeature]External captures must stop before metadata adoption"
            );
        }
        let mut pd = self.source_pd().await?;
        if let Some(scope) = &keyspace {
            pd = pd.source_for_keyspace(Some(scope)).await?;
        }
        ensure!(
            pd.cluster_id == source,
            "native adoption source cluster changed"
        );
        let (physical, logical) = pd.tso().await?;
        baseline(
            &info,
            &status,
            &loaded,
            (physical as u64) << 18 | logical as u64,
        )?;
        ensure!(
            loaded.keyspace == space,
            "native feed belongs to another keyspace"
        );
        let uri = info["sink-uri"]
            .as_str()
            .context("missing legacy sink-uri")?
            .to_owned();
        ensure!(
            crate::sql_sink::is_sql(&uri),
            "[CDC:ErrRustUnsupportedFeature]legacy adoption currently requires a SQL sink"
        );
        crate::sink_plugin::require_for_uri(&uri)?;
        let bound = crate::config_binding::bind_update(&serde_json::to_vec(
            &json!({"sink_uri":uri,"replica_config":loaded.replica}),
        )?)?;
        let prepared =
            crate::replica_validation::prepare(&bound, crate::preflight_storage::check).await?;
        crate::native_create::runtime_guard(&prepared.replica, &uri).await?;
        ensure!(
            crate::native_create::redo(&prepared.replica, &uri)?.is_none(),
            "[CDC:ErrRustUnsupportedFeature]legacy redo adoption is not implemented"
        );
        let downstream = crate::sql_batch::project(&uri, &prepared.replica)?;
        crate::sql_sink::check_server_timezone(&downstream)?;
        let mut connection = crate::sql_sink::connect(&downstream).await?;
        crate::resume::check_target(&mut connection, source).await?;
        let filter = crate::native_create::filter(&prepared.replica)?;
        let mut sorter = self.base.sorter.clone();
        sorter.memory_quota_bytes = prepared.replica["memory_quota"]
            .as_u64()
            .context("missing legacy memory quota")?;
        sorter.validate()?;
        let integrity = serde_json::from_value(prepared.replica["integrity"].clone())?;
        let native = crate::native_create::Feed {
            ordered_transactions: crate::replica_validation::ordered_transactions(
                &prepared.replica,
            ),
            sink_uri: uri,
            downstream: Some(downstream),
            replica: prepared.replica.clone(),
            created_at: info["create-time"]
                .as_str()
                .context("missing legacy create-time")?
                .to_owned(),
            gid: loaded.gid,
            epoch: Some(unsigned(&info, "epoch")?),
            creator_version: Some(
                info["creator-version"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            ),
        };
        let mut next = self.manifest.clone();
        next.feeds.insert(
            id.clone(),
            Entry {
                id: name.clone(),
                native: Some(native),
                mq_rebind: None,
                storage_scope_update: None,
                broker_scope_update: None,
                keyspace,
                table: String::new(),
                filter: Some(filter),
                redo: None,
                generation: None,
                draining: false,
                kafka: None,
                pulsar: None,
                storage: None,
                sink_plugin: None,
                force_replicate: prepared.replica["force_replicate"]
                    .as_bool()
                    .unwrap_or(false),
                integrity,
                sorter,
                snapshot: false,
                start_ts: Some(loaded.start_ts),
                target_ts: unsigned(&info, "target-ts")?,
                checkpoint_override: Some(loaded.checkpoint_ts),
                resume: None,
                batch_size: 256,
                state: info["state"].as_str().unwrap().to_owned(),
                error: None,
                last_error: None,
            },
        );
        let temporary = format!(
            "{source}:creating:{}:{id}:{}",
            self.manifest.controller_id,
            uuid::Uuid::new_v4()
        );
        pd.protect(&temporary, loaded.checkpoint_ts).await?;
        self.native_records.insert(id.clone(), record);
        // Native info, unchanged native status bytes, and the execution
        // baseline either commit together or leave this controller fenced.
        self.persist_observed(next, vec![status_record]).await?;
        let mut current_pd = self.feed_pd(&id).await?;
        current_pd
            .protect(&self.key(&id), loaded.checkpoint_ts)
            .await?;
        if let Err(error) = pd.release(&temporary).await {
            log::warn!("legacy admission GC lease retains bounded protection: {error:#}");
        }
        log::info!(
            "adopted native SQL changefeed {id} at checkpoint {}",
            loaded.checkpoint_ts
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "adoption/tests.rs"]
mod tests;
