//! Versioned native SQL catalog. A snapshot starts a history, complete DDLs
//! append table replacements and tombstones. The shared head is the sole
//! visibility boundary, including across capture replacement and reset.
use super::*;
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::presence::SchemaRecord;

const MAGIC: &[u8] = b"TSCH\x02";
const SNAPSHOT_INTERVAL: usize = 64;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    ts: u64,
    snapshot: bool,
    data: SchemaRecord,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    ts: u64,
    reset: Option<String>,
    versions: Vec<Version>,
    intent: Option<SchemaRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    ts: u64,
    job: String,
    // Keep the participating tables with the intent across witness updates and takeovers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    blocked: Vec<i64>,
    witness: Option<Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    next_key: u64,
    upsert: Vec<Member>,
    removed: Vec<u64>,
    views: Option<Vec<Value>>,
}

impl Delta {
    fn between(before: &Catalog, after: &Catalog) -> Result<Self> {
        ensure!(
            before.filter == after.filter
                && before.table_route == after.table_route
                && before.force_replicate == after.force_replicate
                && before.next_key <= after.next_key,
            "DDL changed catalog selection"
        );
        // Member keys increase with creation and survive rename/truncate.
        // Walk both ordered lists once. Never serialize unchanged members.
        let mut old = before.tables.iter().peekable();
        let mut upsert = Vec::new();
        let mut removed = Vec::new();
        for member in &after.tables {
            while old.peek().is_some_and(|m| m.key < member.key) {
                removed.push(old.next().unwrap().key);
            }
            if let Some(prev) = old.next_if(|m| m.key == member.key) {
                if prev.deferred_validation == member.deferred_validation
                    && prev.filtered_data == member.filtered_data
                    && prev.schema == member.schema
                {
                    continue;
                }
            } else {
                ensure!(member.key >= before.next_key, "schema member order changed");
            }
            upsert.push(member.clone());
        }
        removed.extend(old.map(|m| m.key));
        Ok(Self {
            next_key: after.next_key,
            upsert,
            removed,
            views: (before.views != after.views).then(|| after.views.clone()),
        })
    }
}

// Keep the logical member key stable across rename and truncate. A dropped
// member must not be resurrected when the same name is created again.
struct Replay {
    catalog: Catalog,
    members: BTreeMap<u64, Member>,
}

impl Replay {
    fn new(mut catalog: Catalog) -> Result<Self> {
        let count = catalog.tables.len();
        let members = std::mem::take(&mut catalog.tables)
            .into_iter()
            .map(|member| (member.key, member))
            .collect::<BTreeMap<_, _>>();
        ensure!(
            catalog.catalog_version == 1
                && members.len() == count
                && members
                    .keys()
                    .all(|key| *key > 0 && *key < catalog.next_key),
            "invalid schema snapshot"
        );
        Ok(Self { catalog, members })
    }

    fn apply(&mut self, delta: Delta) -> Result<()> {
        ensure!(
            delta.next_key >= self.catalog.next_key,
            "schema member sequence regressed"
        );
        for key in delta.removed {
            ensure!(
                self.members.remove(&key).is_some(),
                "missing schema tombstone target"
            );
        }
        let mut seen = BTreeSet::new();
        for member in delta.upsert {
            ensure!(
                member.key < delta.next_key
                    && seen.insert(member.key)
                    && (member.key >= self.catalog.next_key
                        || self.members.contains_key(&member.key)),
                "invalid schema member replacement"
            );
            self.members.insert(member.key, member);
        }
        self.catalog.next_key = delta.next_key;
        if let Some(views) = delta.views {
            self.catalog.views = views;
        }
        Ok(())
    }

    fn finish(mut self) -> Catalog {
        self.catalog.tables = self.members.into_values().collect();
        self.catalog
    }
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let encoder = zstd::stream::Encoder::new(Vec::new(), 1)?;
    let mut writer = std::io::BufWriter::with_capacity(64 * 1024, encoder);
    serde_json::to_writer(&mut writer, value)?;
    Ok(writer
        .into_inner()
        .map_err(|err| err.into_error())?
        .finish()?)
}

fn unpack<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(serde_json::from_reader(zstd::stream::Decoder::new(bytes)?)?)
}

fn decode_intent(checkpoint: u64, bytes: &[u8]) -> Result<Intent> {
    let intent: Intent = unpack(bytes)?;
    ensure!(
        checkpoint.checked_add(1) == Some(intent.ts),
        "invalid pending DDL boundary"
    );
    Ok(intent)
}

// Identical snapshots and DDL deltas can share one immutable local record.
// A feed's selection, revision, reset token and pending DDL stay in its own head.
fn local_key(config: &Config, data: &SchemaRecord) -> Vec<u8> {
    let mut key = config
        .authority
        .as_ref()
        .map_or(0, |a| a.etcd_cluster)
        .to_be_bytes()
        .to_vec();
    key.extend_from_slice(
        &config
            .keyspace
            .as_ref()
            .map_or(u32::MAX, |k| k.id)
            .to_be_bytes(),
    );
    key.extend_from_slice(&data.digest);
    key
}

fn cache(config: &Config, data: &SchemaRecord, bytes: Option<Vec<u8>>) {
    if let Some(db) = &config.node_store {
        if let Err(error) = db.schema_write(local_key(config, data), bytes) {
            log::warn!("schema store cache update failed: {error:#}");
        }
    }
}

async fn load(config: &Config, store: &ManifestStore, data: &SchemaRecord) -> Result<Vec<u8>> {
    if let Some(db) = &config.node_store {
        match db.schema_get(&local_key(config, data)) {
            Ok(Some(bytes)) if data.valid(&bytes) => return Ok(bytes),
            Ok(None) => {}
            Ok(Some(_)) => log::warn!("local schema checksum mismatch, reloading shared history"),
            Err(error) => {
                log::warn!("local schema unavailable, reloading shared history: {error:#}")
            }
        }
    }
    let bytes = store.schema_record(data).await?;
    cache(config, data, Some(bytes.clone()));
    Ok(bytes)
}

impl Head {
    fn parse(raw: &[u8]) -> Result<Self> {
        let head: Self = unpack(
            raw.strip_prefix(MAGIC)
                .context("invalid schema store format")?,
        )?;
        let last = head.versions.last().context("empty schema history")?;
        ensure!(
            head.versions[0].snapshot
                && head.versions[0].ts > 0
                && head
                    .versions
                    .windows(2)
                    .all(|v| v[0].ts < v[1].ts && v[0].data.epoch < v[1].data.epoch)
                && match &head.intent {
                    Some(data) =>
                        head.ts >= last.ts && head.ts < u64::MAX && data.epoch > last.data.epoch,
                    None => head.ts == last.ts,
                },
            "invalid schema history boundary"
        );
        Ok(head)
    }

    fn range(&self, requested: u64) -> Result<&[Version]> {
        let end = self.versions.partition_point(|v| v.ts <= requested);
        let start = self.versions[..end]
            .iter()
            .rposition(|v| v.snapshot)
            .ok_or_else(|| SnapshotLostByGc::new(requested, self.versions[0].ts))?;
        Ok(&self.versions[start..end])
    }

    async fn catalog(
        &self,
        config: &Config,
        store: &ManifestStore,
        requested: u64,
    ) -> Result<Catalog> {
        let versions = self.range(requested)?;
        let mut replay = Replay::new(unpack(&load(config, store, &versions[0].data).await?)?)?;
        for version in &versions[1..] {
            replay.apply(unpack(&load(config, store, &version.data).await?)?)?;
        }
        Ok(replay.finish())
    }

    async fn pending(&self, store: &ManifestStore) -> Result<Option<Intent>> {
        let Some(data) = &self.intent else {
            return Ok(None);
        };
        decode_intent(self.ts, &store.schema_record(data).await?).map(Some)
    }

    async fn publish(
        &self,
        store: &mut ManifestStore,
        data: &SchemaRecord,
        bytes: &[u8],
        retire: Vec<std::ops::Range<u64>>,
    ) -> Result<()> {
        let start = std::time::Instant::now();
        let mut raw = MAGIC.to_vec();
        raw.extend(encode(self)?);
        let size = raw.len();
        let remaining = crate::presence::MANIFEST_BYTES.saturating_sub(size);
        let level = if remaining < crate::presence::MANIFEST_BYTES / 10 {
            log::Level::Warn
        } else {
            log::Level::Info
        };
        log::log!(level,
            "native SQL catalog ts={} versions={} head_bytes={size} remaining_bytes={remaining} compressed_bytes={} head_encode_ms={}",
            self.ts, self.versions.len(), bytes.len(), start.elapsed().as_millis()
        );
        store.publish_schema(raw, data, bytes, retire).await
    }

    async fn intent(&mut self, store: &mut ManifestStore, intent: Intent) -> Result<()> {
        let bytes = encode(&intent)?;
        let data = SchemaRecord::new(store.revision(), &bytes);
        let old = self.intent.replace(data.clone());
        self.ts = intent.ts.checked_sub(1).context("invalid DDL timestamp")?;
        self.publish(
            store,
            &data,
            &bytes,
            old.into_iter().map(|v| v.epoch..data.epoch).collect(),
        )
        .await
    }
}

// An acknowledged reset can be retried after the snapshot has been published
// but before the coordinator has removed the intent from its manifest.
pub(super) fn reset_matches(raw: &[u8], token: &str) -> Result<bool> {
    Ok(Head::parse(raw)?.reset.as_deref() == Some(token))
}

async fn load_head(config: &Config, feed: &str) -> Result<Option<(ManifestStore, Head)>> {
    let mut store = store(config, feed)?;
    let Some(raw) = store.load().await? else {
        return Ok(None);
    };
    Ok(Some((store, Head::parse(&raw)?)))
}

// Observers only need the visible catalog, never the pending DDL payload.
pub(crate) async fn current(config: &Config, feed: &str) -> Result<Option<(u64, Catalog)>> {
    let Some((store, head)) = load_head(config, feed).await? else {
        return Ok(None);
    };
    Ok(Some((
        head.ts,
        head.catalog(config, &store, head.ts).await?,
    )))
}

// Balancing must skip an unfinished DDL before reading any history chunks.
pub(crate) async fn ready_catalog(config: &Config, feed: &str) -> Result<Option<Catalog>> {
    let Some((store, head)) = load_head(config, feed).await? else {
        return Ok(None);
    };
    if head.intent.is_some() {
        return Ok(None);
    }
    head.catalog(config, &store, head.ts).await.map(Some)
}

pub(super) async fn read(config: &Config, store: &ManifestStore, raw: &[u8]) -> Result<State> {
    let head = Head::parse(raw)?;
    let (pending, blocked) = match head.pending(store).await? {
        Some(i) => (Some((i.ts, i.job)), i.blocked),
        None => (None, vec![]),
    };
    let catalog = head.catalog(config, store, head.ts).await?;
    Ok(State {
        ts: head.ts,
        catalog,
        reset: head.reset,
        pending,
        blocked,
    })
}

// Progress and control paths only need the head, even with a large pending job.
pub(crate) async fn barrier(config: &Config, feed: &str) -> Result<Option<u64>> {
    Ok(load_head(config, feed).await?.map(|(_, head)| head.ts))
}

pub(crate) async fn pending_ts(config: &Config, feed: &str) -> Result<Option<u64>> {
    Ok(load_head(config, feed)
        .await?
        .and_then(|(_, head)| head.intent.map(|_| head.ts + 1)))
}

pub(crate) async fn physical_catalog(
    config: &Config,
    feed: &str,
    requested: u64,
) -> Result<Catalog> {
    let _timer = crate::ticdc_metrics::operations::schema_query("retained_catalog");
    let (store, head) = load_head(config, feed)
        .await?
        .context("missing native SQL catalog")?;
    check_schema_floor(requested, head.versions[0].ts).await?;
    ensure!(
        head.intent.is_none() || requested <= head.ts,
        "schema request crosses pending DDL"
    );
    head.catalog(config, &store, requested).await
}

fn evict(config: &Config, old: &[Version], keep: &[Version]) {
    for v in old {
        if !keep.iter().any(|k| k.data.digest == v.data.digest) {
            cache(config, &v.data, None);
        }
    }
}

pub(super) async fn snapshot(
    config: &Config,
    store: &mut ManifestStore,
    state: &State,
    old: Option<&[u8]>,
) -> Result<()> {
    ensure!(
        state.ts > 0 && state.pending.is_none() && state.blocked.is_empty(),
        "invalid schema baseline"
    );
    let previous = old.map(Head::parse).transpose()?;
    let bytes = encode(&state.catalog)?;
    let data = SchemaRecord::new(store.revision(), &bytes);
    let head = Head {
        ts: state.ts,
        reset: state.reset.clone(),
        intent: None,
        versions: vec![Version {
            ts: state.ts,
            snapshot: true,
            data: data.clone(),
        }],
    };
    head.publish(
        store,
        &data,
        &bytes,
        std::iter::once(0..data.epoch).collect(),
    )
    .await?;
    cache(config, &data, Some(bytes));
    if let Some(old) = previous {
        evict(config, &old.versions, &head.versions);
    }
    Ok(())
}

pub(in crate::catalog) async fn begin(
    config: &Config,
    feed: &str,
    ts: u64,
    job: String,
    blocked: &[i64],
) -> Result<()> {
    let (mut store, mut head) = load_head(config, feed)
        .await?
        .context("native catalog disappeared")?;
    ensure!(
        head.intent.is_none() && head.ts < ts,
        "native DDL boundary changed"
    );
    head.intent(
        &mut store,
        Intent {
            ts,
            job,
            blocked: blocked.to_vec(),
            witness: None,
        },
    )
    .await
}

impl Head {
    fn compact(&mut self, checkpoint: u64) -> Vec<Version> {
        // Keep the last snapshot at or before the safe boundary and all
        // later deltas. A pending intent can never advance this floor.
        let keep = self
            .versions
            .iter()
            .rposition(|v| v.snapshot && v.ts <= checkpoint)
            .unwrap_or(0);
        self.versions.drain(..keep).collect()
    }
}

pub(in crate::catalog) async fn finish(
    config: &Config,
    feed: &str,
    before: &Catalog,
    after: &Catalog,
    ts: u64,
) -> Result<()> {
    let (mut store, mut head) = load_head(config, feed)
        .await?
        .context("native catalog disappeared")?;
    ensure!(
        head.ts.checked_add(1) == Some(ts),
        "native DDL boundary changed"
    );
    let intent = head.intent.take().context("missing native DDL intent")?;
    let full = head.range(head.ts)?.len() >= SNAPSHOT_INTERVAL;
    let start = std::time::Instant::now();
    let bytes = if full {
        encode(after)?
    } else {
        encode(&Delta::between(before, after)?)?
    };
    log::debug!(
        "schema version ts={ts} snapshot={full} encode_ms={}",
        start.elapsed().as_millis()
    );
    let data = SchemaRecord::new(store.revision(), &bytes);
    let mut retire = Vec::with_capacity(2);
    retire.push(intent.epoch..data.epoch);
    // Rotation bounds the recovery log to two generations. Optional GC
    // retires the older one early once coordinator progress covers its successor.
    let floor = if full {
        head.versions.last().unwrap().ts
    } else if crate::ddl::schema_store_options::configured().enable_gc
        && head.versions.len() > SNAPSHOT_INTERVAL
    {
        config
            .sql_progress
            .as_ref()
            .context("missing SQL progress")?
            .load(
                config.authority.as_ref().context("missing SQL owner")?,
                feed,
            )
            .await?
    } else {
        0
    };
    let removed = head.compact(floor);
    if !removed.is_empty() {
        retire.push(0..head.versions[0].data.epoch);
    }
    head.versions.push(Version {
        ts,
        snapshot: full,
        data: data.clone(),
    });
    head.ts = ts;
    head.publish(&mut store, &data, &bytes, retire).await?;
    cache(config, &data, Some(bytes));
    evict(config, &removed, &head.versions);
    Ok(())
}

pub(super) async fn witness(config: &Config, feed: &str, ts: u64, current: Value) -> Result<Value> {
    let (mut store, mut head) = load_head(config, feed)
        .await?
        .context("missing SQL catalog")?;
    let mut intent = head.pending(&store).await?.context("missing DDL intent")?;
    ensure!(intent.ts == ts, "DDL intent changed");
    if let Some(saved) = intent.witness {
        return Ok(saved);
    }
    intent.witness = Some(current.clone());
    head.intent(&mut store, intent).await?;
    Ok(current)
}

pub(super) async fn remove(config: &Config, feed: &str) -> Result<()> {
    let mut store = store(config, feed)?;
    let raw = store.load().await?;
    // Deletion does not depend on being able to decode a damaged head.
    let old = raw.as_deref().and_then(|bytes| Head::parse(bytes).ok());
    store.clear_schema().await?;
    if let Some(head) = old {
        evict(config, &head.versions, &[]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"]},"next_key":3,
            "tables":[{"key":1,"schema":{"id":101,"table_name":"a"}},
                      {"key":2,"schema":{"id":102,"table_name":"b"}}]
        }))
        .unwrap()
    }

    fn version(ts: u64, full: bool) -> Version {
        Version {
            ts,
            snapshot: full,
            data: SchemaRecord::new(ts, &ts.to_be_bytes()),
        }
    }

    #[test]
    fn independent_versions_keep_tombstones_routes_and_delivery_flags() -> Result<()> {
        let first = catalog();
        let mut next = first.clone();
        next.tables[1].schema["id"] = json!(103);
        next.tables[1].filtered_data = true;
        let delta = Delta::between(&first, &next)?;
        assert_eq!(delta.upsert.len(), 1);
        assert_eq!(delta.upsert[0].key, 2);
        let mut replay = Replay::new(first)?;
        replay.apply(unpack(&encode(&delta)?)?)?;
        let mut last = next.clone();
        last.tables.remove(0);
        last.tables[0].deferred_validation = true;
        last.tables[0].schema["ticdc_rs_target"] = json!({"db":"dst","table":"b"});
        last.views.push(json!({"name":"v"}));
        let delta = Delta::between(&next, &last)?;
        assert_eq!(delta.removed, vec![1]);
        replay.apply(delta)?;
        assert_eq!(
            serde_json::to_value(replay.finish())?,
            serde_json::to_value(last)?
        );
        Ok(())
    }

    #[test]
    fn pending_ddl_must_directly_follow_the_catalog_checkpoint() -> Result<()> {
        let bytes = encode(&Intent {
            ts: 42,
            job: "job".into(),
            blocked: vec![0, 13, 17],
            witness: Some(json!(123)),
        })?;
        let pending = decode_intent(41, &bytes)?;
        assert_eq!(pending.job, "job");
        assert_eq!(pending.witness, Some(json!(123)));
        let mut state = State {
            ts: 41,
            catalog: catalog(),
            pending: Some((pending.ts, pending.job)),
            blocked: pending.blocked,
            reset: None,
        };
        state.check_pending(42)?;
        assert!(state.check_pending(41).is_err());
        assert!(state.check_pending(43).is_err());
        assert_eq!(state.pending_for(13), Some(42));
        assert_eq!(state.pending_for(17), Some(42));
        assert_eq!(state.pending_for(14), None);
        state.ts = 42;
        state.pending = None;
        assert!(state.check_pending(42).is_err());
        assert!(state.check_pending(43).is_err());
        assert_eq!(state.pending_for(13), None);
        for ts in [40, 42, u64::MAX] {
            assert!(decode_intent(ts, &bytes).is_err());
        }
        Ok(())
    }

    #[test]
    fn reset_retry_uses_token_without_fetching_history() -> Result<()> {
        let head = Head {
            ts: 10,
            reset: Some("done".into()),
            intent: None,
            versions: vec![version(10, true)],
        };
        let mut raw = MAGIC.to_vec();
        raw.extend(encode(&head)?);
        assert!(reset_matches(&raw, "done")?);
        assert!(!reset_matches(&raw, "another")?);
        assert!(reset_matches(&encode(&catalog())?, "done").is_err());
        assert!(reset_matches(MAGIC, "done").is_err());
        Ok(())
    }

    #[test]
    fn history_gc_keeps_the_preceding_snapshot_and_its_required_deltas() -> Result<()> {
        let mut head = Head {
            ts: 50,
            reset: None,
            intent: None,
            versions: vec![
                version(10, true),
                version(20, false),
                version(30, true),
                version(40, false),
                version(50, false),
            ],
        };
        assert_eq!(head.range(29)?.len(), 2);
        assert_eq!(head.range(30)?.len(), 1);
        assert!(head.compact(29).is_empty());
        assert_eq!(head.compact(45).len(), 2);
        assert!(head.range(29).err().unwrap().is::<SnapshotLostByGc>());
        assert_eq!(head.range(30)?[0].ts, 30);
        assert_eq!(head.range(45)?.last().unwrap().ts, 40);
        assert_eq!(head.range(51)?.last().unwrap().ts, 50);
        Ok(())
    }

    #[test]
    fn local_versions_survive_sorter_restart_and_reject_corrupt_bytes() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let raw = encode(&catalog())?;
        let record = SchemaRecord::new(0, &raw);
        let mut config = Config::from_env()?;
        let key = local_key(&config, &record);
        let node = crate::sorter::Node::start(&root.join("events"))?;
        node.open_schema(&root.join("history"))?;
        config.node_store = Some(node);
        cache(&config, &record, Some(raw.clone()));
        drop(config.node_store.take());
        let node = crate::sorter::Node::start(&root.join("events"))?;
        node.open_schema(&root.join("history"))?;
        assert!(record.valid(&node.schema_get(&key)?.unwrap()));
        node.schema_write(key.clone(), Some(vec![0]))?;
        assert!(!record.valid(&node.schema_get(&key)?.unwrap()));
        node.schema_write(key.clone(), None)?;
        assert!(node.schema_get(&key)?.is_none());
        drop(node);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn versioned_catalog_recovers_large_snapshots_and_ddl_after_cold_takeover() -> Result<()>
    {
        use crate::presence::Presence;
        let endpoint = std::env::var("BLACKHOLE_TEST_PD")?;
        let cluster = format!("schema-test-{}", uuid::Uuid::new_v4());
        let (failed, _receiver) = tokio::sync::watch::channel(false);
        let mut presence = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed).await?;
        ensure!(presence.try_lead().await?, "test coordinator not elected");
        let mut config = Config::from_env()?;
        config.authority = Some(presence.authority()?);
        config.sql_progress = Some(serde_json::from_value(
            json!({"name":"schema-test","identity":"one"}),
        )?);
        let feed = "test";
        let mut storage = store(&config, feed)?;
        assert!(storage.load().await?.is_none());
        let mut original = catalog();
        use rand::{RngCore, SeedableRng};
        let mut noise = vec![0; 1200 * 1024];
        rand::rngs::StdRng::seed_from_u64(42).fill_bytes(&mut noise);
        original.tables[0].schema["comment"] = json!(hex::encode(&noise));
        let mut state = State {
            ts: 10,
            catalog: original,
            pending: None,
            blocked: vec![],
            reset: None,
        };
        assert!(encode(&state.catalog)?.len() > crate::presence::MANIFEST_BYTES);
        snapshot(&config, &mut storage, &state, None).await?;
        let mut stale = storage.clone();
        begin(&config, feed, 20, "ALTER".into(), &[0, 13, 17]).await?;
        assert!(snapshot(&config, &mut stale, &state, None).await.is_err());
        assert_eq!(witness(&config, feed, 20, json!(123)).await?, json!(123));
        assert_eq!(witness(&config, feed, 20, json!(456)).await?, json!(123));
        let pending = super::super::read(&config, feed).await?.unwrap();
        assert_eq!(pending.ts, 19);
        pending.check_pending(20)?;
        assert_eq!(pending.pending_for(13), Some(20));
        assert_eq!(pending.pending_for(17), Some(20));
        assert_eq!(pending.pending_for(14), None);
        assert_eq!(pending_ts(&config, feed).await?, Some(20));
        assert!(physical_catalog(&config, feed, 20).await.is_err());
        assert_eq!(pending.pending, Some((20, "ALTER".to_string())));
        assert!(ready_catalog(&config, feed).await?.is_none());
        // A missing intent payload blocks DDL recovery, not observation of T-1.
        let valid = storage.load().await?.unwrap();
        let mut missing = Head::parse(&valid)?;
        missing.intent.as_mut().unwrap().digest[0] ^= 1;
        let mut raw = MAGIC.to_vec();
        raw.extend(encode(&missing)?);
        storage.commit(raw).await?;
        assert!(super::super::read(&config, feed).await.is_err());
        assert!(ready_catalog(&config, feed).await?.is_none());
        assert_eq!(current(&config, feed).await?.unwrap().0, 19);
        storage.commit(valid).await?;
        let mut after = state.catalog.clone();
        after.tables[1].schema["table_name"] = json!("renamed");
        finish(&config, feed, &state.catalog, &after, 20).await?;
        let head = Head::parse(&storage.load().await?.unwrap())?;
        assert_eq!(head.versions.len(), 2);
        assert!(head.versions[1].data.bytes < 1024);
        assert!(head.intent.is_none());
        let completed = super::super::read(&config, feed).await?.unwrap();
        assert!(completed.blocked.is_empty() && completed.pending_for(13).is_none());
        assert_eq!(pending_ts(&config, feed).await?, None);
        assert!(ready_catalog(&config, feed).await?.is_some());
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let node = crate::sorter::Node::start(&root.join("events"))?;
        node.open_schema(&root.join("history"))?;
        config.node_store = Some(node);
        let old = physical_catalog(&config, feed, 19).await?;
        assert_eq!(old.tables[1].schema["table_name"], "b");
        cache(&config, &head.versions[0].data, Some(vec![0]));
        let new = physical_catalog(&config, feed, 20).await?;
        assert_eq!(new.tables[1].schema["table_name"], "renamed");
        assert_eq!(new.tables[0].schema, old.tables[0].schema);
        let bytes = storage.load().await?.unwrap();
        state.ts = 5;
        state.catalog = catalog();
        state.reset = Some("reset".to_string());
        snapshot(&config, &mut storage, &state, Some(&bytes)).await?;
        assert!(storage.schema_record(&head.versions[0].data).await.is_err());
        assert_eq!(barrier(&config, feed).await?, Some(5));
        remove(&config, feed).await?;
        assert!(storage.load().await?.is_none());
        snapshot(&config, &mut storage, &state, None).await?;
        let mut current = state.catalog;
        let first = Head::parse(&storage.load().await?.unwrap())?.versions[0].clone();
        for ts in 12..=139 {
            begin(&config, feed, ts, "change".into(), &[]).await?;
            let mut next = current.clone();
            next.tables[0].schema["revision"] = json!(ts);
            finish(&config, feed, &current, &next, ts).await?;
            current = next;
        }
        let rotated = Head::parse(&storage.load().await?.unwrap())?;
        assert_eq!(rotated.versions.len(), SNAPSHOT_INTERVAL + 1);
        assert_eq!(rotated.versions[0].ts, 75);
        assert!(storage.schema_record(&first.data).await.is_err());
        drop(config.node_store.take());
        for ts in [75, 138, 139] {
            let at = physical_catalog(&config, feed, ts).await?;
            assert_eq!(at.tables[0].schema["revision"], json!(ts));
        }
        remove(&config, feed).await?;
        drop(config);
        presence.close().await;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
