//! Startup import of native feeds under the owner and manifest CAS.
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

fn selected(info: &Value, source: u64, name: &str) -> bool {
    source_record(info, source)
        && info["namespace"].as_str().unwrap_or("default") == "default"
        && (info["keyspace-id"].is_null() || info["keyspace-id"].as_u64() == Some(0))
        && verify_identity(info, "default", name).is_ok()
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
    verify_identity(info, space, name)?;
    Ok(scope)
}

// Older TiFlow records use the lookup name. New-architecture records
// carry an immutable GID even on Classic. Never invent a replacement for it.
fn verify_identity(info: &Value, space: &str, name: &str) -> Result<()> {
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
    Ok(())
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
    // where TiCDC has explicitly recorded an unfinished table barrier.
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
        "[CDC:ErrRustUnsupportedFeature]legacy adoption requires a normal or stopped feed without errors");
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
                    if selected(&info, source, &name) {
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
        if keyspace.is_some() || !info["id"].is_null() {
            scoped_status(&info, &status)?;
            if info["id"].is_null() {
                info["id"] = json!({"display":{"name":name,"keyspace":space},"id":crate::native_create::Gid::new()});
            }
        }
        let loaded =
            native_metadata::legacy::load(&info, &status, &name, crate::native_create::Gid::new())?;
        ensure!(
            loaded.name == name && loaded.lookup_identity_used == info["id"].is_null(),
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
        let pd_sink = crate::kafka::is_kafka(&uri)
            || crate::pulsar::is_pulsar(&uri)
            || crate::storage::is_storage(&uri);
        ensure!(
            crate::sql_sink::is_sql(&uri) || pd_sink,
            "[CDC:ErrRustUnsupportedFeature]adoption requires SQL, Kafka, Pulsar or object storage"
        );
        crate::sink_plugin::require_for_uri(&uri)?;
        let bound = crate::config_binding::bind_update(&serde_json::to_vec(
            &json!({"sink_uri":uri,"replica_config":loaded.replica}),
        )?)?;
        let prepared =
            crate::replica_validation::prepare(&bound, crate::preflight_storage::check).await?;
        crate::native_create::runtime_guard(&prepared.replica, &uri).await?;
        // Start a separate archive at the *delivered* checkpoint. Never
        // append to Go's files or skip input up to its redo resolved-ts.
        let redo = crate::native_create::redo(&prepared.replica, &uri)?;
        let generation = redo
            .as_ref()
            .map(|_| crate::redo::managed::unique_id())
            .transpose()?;
        let (downstream, kafka, pulsar, storage) = if pd_sink {
            let spec = crate::mq::Spec::native(&uri, &prepared.replica)?.with_cluster_id(cluster);
            match spec {
                crate::mq::Spec::Kafka(kafka) => (None, Some(*kafka), None, None),
                crate::mq::Spec::Pulsar(pulsar) => (None, None, Some(*pulsar), None),
                crate::mq::Spec::Storage(storage) => (None, None, None, Some(*storage)),
                _ => anyhow::bail!("missing native broker binding"),
            }
        } else {
            let downstream = crate::sql_batch::project(&uri, &prepared.replica)?;
            crate::sql_sink::check_server_timezone(&downstream)?;
            let mut connection = crate::sql_sink::connect(&downstream).await?;
            crate::resume::check_target(&mut connection, source).await?;
            (Some(downstream), None, None, None)
        };
        let filter = crate::native_create::filter(&prepared.replica)?;
        let mut sorter = self.base.sorter.clone();
        sorter.memory_quota_bytes = prepared.replica["memory_quota"]
            .as_u64()
            .context("missing legacy memory quota")?;
        sorter.validate()?;
        let integrity = serde_json::from_value(prepared.replica["integrity"].clone())?;
        let native = crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: uri,
            downstream,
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
                pd_sink,
                mq_rebind: None,
                storage_scope_update: None,
                broker_scope_update: None,
                keyspace,
                table: String::new(),
                filter: Some(filter),
                redo,
                generation,
                draining: false,
                kafka,
                pulsar,
                storage,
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
            "adopted native changefeed {id} at checkpoint {}",
            loaded.checkpoint_ts
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> Value {
        serde_json::from_str::<Value>(include_str!(
            "../../../tests/fixtures/legacy-adoption-native.json"
        ))
        .unwrap()["cases"][0]
            .clone()
    }
    #[test]
    fn legacy_selection_preserves_foreign_namespaces_sources_and_current_records() {
        let row = sample();
        let info = &row["info"];
        let source = info["upstream-id"].as_u64().unwrap();
        assert!(selected(info, source, "sample"));
        assert!(!selected(info, source + 1, "sample"));
        for (field, value) in [
            ("namespace", json!("other")),
            ("keyspace-id", json!(42)),
            ("id", json!({"display":{"name":"other"}})),
            ("creator-version", json!(crate::native_create::VERSION)),
            ("creator-version", json!("v8.5.8-rust.0.1.0")),
        ] {
            let mut foreign = info.clone();
            foreign[field] = value;
            assert!(!selected(&foreign, source, "sample"));
        }
        assert!(!selected(&Value::Null, source, "sample"));
    }
    #[test]
    fn classic_new_arch_identity_matches_path_and_retains_gid() {
        let mut row = sample();
        let info = &mut row["info"];
        let source = info["upstream-id"].as_u64().unwrap();
        info["id"] = json!({"display":{"name":"main","keyspace":"default","namespace":"default"},"id":{"high":7,"low":11}});
        assert!(selected(info, source, "main"));
        assert!(!selected(info, source, "other"));
        let loaded = native_metadata::legacy::load(
            info,
            &Value::Null,
            "main",
            crate::native_create::Gid::new(),
        )
        .unwrap();
        assert!(!loaded.lookup_identity_used);
        assert_eq!((loaded.gid.high, loaded.gid.low), (7, 11));
        info["id"]["display"]["keyspace"] = json!("other");
        assert!(!selected(info, source, "main"));
        info["id"]["display"]["keyspace"] = json!("default");
        info["id"]["id"] = json!({"high":0,"low":0});
        assert!(!selected(info, source, "main"));
    }

    #[test]
    fn legacy_baseline_requires_saved_checkpoint_and_keeps_paused_state() {
        let row = sample();
        let mut info = row["info"].clone();
        let status = &row["status"];
        let loaded = native_metadata::legacy::load(
            &info,
            status,
            row["key"].as_str().unwrap(),
            crate::native_create::Gid::new(),
        )
        .unwrap();
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_ok());
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts - 1).is_err());
        assert!(baseline(&info, &Value::Null, &loaded, loaded.checkpoint_ts).is_err());
        for checkpoint in [0, loaded.start_ts - 1] {
            let invalid = json!({"checkpoint-ts":checkpoint});
            let behind = native_metadata::legacy::load(
                &info,
                &invalid,
                row["key"].as_str().unwrap(),
                crate::native_create::Gid::new(),
            )
            .unwrap();
            assert!(baseline(&info, &invalid, &behind, loaded.checkpoint_ts).is_err());
        }
        info["state"] = json!("stopped");
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_ok());
        assert_eq!(info["state"], "stopped");
        info["state"] = json!("removed");
        assert!(baseline(&info, status, &loaded, loaded.checkpoint_ts).is_err());
    }
    #[test]
    fn scoped_native_paths_and_embedded_ids_must_agree() {
        let prefix = b"/tidb/cdc/sample/";
        assert_eq!(
            info_path(b"/tidb/cdc/sample/SYSTEM/changefeed/info/same", prefix),
            Some(("SYSTEM", "same"))
        );
        for key in [
            "/tidb/cdc/sample/SYSTEM/changefeed/status/same",
            "/tidb/cdc/sample/SYSTEM/changefeed/info/same/extra",
            "/tidb/cdc/sample-other/SYSTEM/changefeed/info/same",
            "/tidb/cdc/sample/__cdc_meta__/changefeed/info/same",
        ] {
            assert!(info_path(key.as_bytes(), prefix).is_none(), "{key}");
        }
        let mut info = sample()["info"].clone();
        info["id"] = json!({"display":{"name":"same","keyspace":"SYSTEM","namespace":"SYSTEM"},"id":{"high":2,"low":1}});
        info["keyspace-id"] = json!(0xfffffe);
        let scope = scoped_identity(&info, "SYSTEM", "same").unwrap();
        assert_eq!(scope.id, 0xfffffe);
        assert!(scoped_identity(&info, "keyspace1", "same").is_err());
        assert!(scoped_identity(&info, "SYSTEM", "other").is_err());
        info["keyspace-id"] = json!(0);
        assert!(scoped_identity(&info, "SYSTEM", "same").is_err());
    }

    #[test]
    fn scoped_native_adoption_rejects_pending_progress() {
        let mut info = sample()["info"].clone();
        let mut status = json!({"checkpoint-ts":100,"progress":1,"min-table-barrier-ts":0});
        scoped_status(&info, &status).unwrap();
        for progress in [2, 3] {
            status["progress"] = json!(progress);
            assert!(scoped_status(&info, &status).is_err());
        }
        status["progress"] = json!(1);
        status["min-table-barrier-ts"] = json!(100);
        assert!(scoped_status(&info, &status).is_err());
        status["min-table-barrier-ts"] = json!(0);
        info["bootstrap-pending"] = json!(true);
        assert!(scoped_status(&info, &status).is_err());
    }

    // Writes only into a private Docker fixture. Use the reference encoder
    // fixture's completed configuration, with live scope/TSO and test tables.
    #[tokio::test]
    #[ignore = "requires disposable NextGen PD/etcd; invoked by the owned adoption scenario"]
    async fn seed_scoped_adoption_records() {
        let pd_url = std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let fixture = std::env::var("TICDC_TEST_SCOPED_ADOPTION_FIXTURE").unwrap();
        let rows: Vec<Value> = serde_json::from_slice(&fs::read(fixture).unwrap()).unwrap();
        let (pd, mut etcd) = crate::discovery::connect_with(&pd_url, Default::default())
            .await
            .unwrap();
        for row in rows {
            let space = row["keyspace"].as_str().unwrap();
            let id = row["keyspace_id"].as_u64().unwrap();
            let name = row["name"].as_str().unwrap();
            let mut info = sample()["completed_info"].clone();
            info["id"] = json!({"display":{"name":name,"keyspace":space,"namespace":space},"id":{"high":35,"low":id}});
            info["upstream-id"] = json!(pd.cluster_id);
            info["keyspace-id"] = row["record_id"].clone();
            info["sink-uri"] = json!("mysql://root@127.0.0.1:3306/");
            info["start-ts"] = row["start"].clone();
            info["target-ts"] = json!(0);
            info["state"] = row["state"].clone();
            info["admin-job-type"] = json!(0);
            info["creator-version"] = json!("v8.5.8");
            info["warning"] = Value::Null;
            info["error"] = Value::Null;
            info["config"]["filter"]["rules"] = json!([row["table"].as_str().unwrap()]);
            let status = json!({"checkpoint-ts":row["checkpoint"],"progress":1,"min-table-barrier-ts":0,"admin-job-type":0});
            use crate::etcdserverpb::{
                compare::TargetUnion, request_op::Request, Compare, PutRequest, RequestOp,
                TxnRequest,
            };
            let mut compare = Vec::new();
            let mut success = Vec::new();
            for (kind, value) in [("info", info), ("status", status)] {
                let key = format!("/tidb/cdc/x211-adoption/{space}/changefeed/{kind}/{name}")
                    .into_bytes();
                compare.push(Compare {
                    key: key.clone(),
                    target_union: Some(TargetUnion::Version(0)),
                    ..Default::default()
                });
                success.push(RequestOp {
                    request: Some(Request::RequestPut(PutRequest {
                        key,
                        value: serde_json::to_vec(&value).unwrap(),
                        lease: 0,
                    })),
                });
            }
            assert!(
                etcd.txn(TxnRequest {
                    compare,
                    success,
                    failure: vec![]
                })
                .await
                .unwrap()
                .into_inner()
                .succeeded
            );
        }
    }
}
